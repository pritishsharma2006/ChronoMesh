package worker

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

type HTTPExecutor struct{ client *http.Client }

func NewHTTPExecutor(concurrency int, trusted []netip.AddrPort) *HTTPExecutor {
	d := destinations{slices.Clone(trusted), net.DefaultResolver.LookupNetIP, (&net.Dialer{}).DialContext}
	// No proxy, redirects, compression negotiation or transport replay on
	// reused connections. Share the client and transport across all slots.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	transport := &http.Transport{
		DialContext: d.dialContext, Protocols: protocols, DisableKeepAlives: true, DisableCompression: true,
		MaxConnsPerHost: concurrency, MaxResponseHeaderBytes: 64 << 10, TLSHandshakeTimeout: 10 * time.Second,
	}
	return &HTTPExecutor{&http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (e *HTTPExecutor) Close() { e.client.CloseIdleConnections() }

func (e *HTTPExecutor) Execute(ctx context.Context, c postgres.ClaimedJob) job.ExecutionResult {
	if c.Task.Validate() != nil {
		return job.ExecutionResult{Failure: job.InvalidTask}
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(c.TimeoutMS)*time.Millisecond)
	defer cancel()
	var body io.Reader
	if c.Method != http.MethodGet && c.Method != http.MethodHead {
		body = bytes.NewReader(c.Payload)
	}
	req, err := http.NewRequestWithContext(context.WithValue(ctx, requestContextKey{}, ctx), c.Method, c.TargetURL, body)
	if err != nil {
		return job.ExecutionResult{Failure: job.InvalidTask}
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("User-Agent", "ChronoMesh/1")
	req.Header.Set("X-ChronoMesh-Job-ID", c.JobID)
	req.Header.Set("X-ChronoMesh-Attempt", strconv.Itoa(int(c.AttemptNumber)))
	resp, err := e.client.Do(req)
	if err != nil {
		return job.ExecutionResult{Failure: requestFailure(ctx, err)}
	}
	defer resp.Body.Close()
	if resp.StatusCode < 100 || resp.StatusCode > 599 {
		return job.ExecutionResult{Failure: job.ResponseRead}
	}
	result := job.ExecutionResult{HTTPStatus: resp.StatusCode}
	// Never read from a switched protocol or drain an unlimited stream.
	if resp.StatusCode != http.StatusSwitchingProtocols {
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, job.MaxExcerpt))
		result.Response = excerpt(data)
		if readErr != nil {
			result.Failure = job.ResponseRead
		}
	}
	if ctx.Err() != nil {
		result.Failure = requestFailure(ctx, ctx.Err())
	}
	if result.Failure == "" && (result.HTTPStatus < 200 || result.HTTPStatus >= 300) {
		result.Failure = job.HTTPStatus
	}
	return result
}

func excerpt(data []byte) string {
	var out strings.Builder
	out.Grow(len(data))
	for len(data) > 0 {
		r, size := utf8.DecodeRune(data)
		if r == 0 || r == utf8.RuneError && size == 1 {
			out.WriteByte('?')
		} else {
			out.Write(data[:size])
		}
		data = data[size:]
	}
	return out.String()
}

func requestFailure(ctx context.Context, err error) job.Failure {
	var cert *tls.CertificateVerificationError
	var record tls.RecordHeaderError
	var netErr net.Error
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		return job.Interrupted
	case errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout():
		return job.Timeout
	case errors.Is(err, errPolicy):
		return job.NetworkPolicy
	case errors.Is(err, errDNS):
		return job.DNS
	case errors.As(err, &cert) || errors.As(err, &record):
		return job.TLS
	default:
		return job.Connection
	}
}
