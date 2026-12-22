package worker

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

func TestNetworkPolicy(t *testing.T) {
	d := destinations{}
	for _, raw := range []string{"0.1.2.3", "0.0.0.0", "10.2.3.4", "127.0.0.1", "172.18.1.1", "192.168.1.1", "100.100.100.200", "100.64.0.1", "169.254.169.254", "168.63.129.16", "192.0.0.192", "192.0.2.5", "198.18.1.1", "203.0.113.10", "224.0.0.1", "255.255.255.255", "240.0.0.1", "::", "::1", "::ffff:127.0.0.1", "::ffff:10.1.1.1", "fe80::1", "fe80::1%eth0", "fc00::1", "fd00:ec2::254", "fd20:ce::254", "ff02::1", "2001:db8::1", "2001::1", "2002:7f00:1::", "64:ff9b::7f00:1", "3fff::1"} {
		ip := netip.MustParseAddr(raw)
		if d.permits(ip, 80, true) {
			t.Error("allowed", raw)
		}
		if !ip.IsPrivate() && !ip.IsLoopback() || strings.HasSuffix(raw, "::254") {
			trusted := destinations{trusted: []netip.AddrPort{netip.AddrPortFrom(ip.Unmap(), 80)}}
			if trusted.permits(ip, 80, true) {
				t.Error("overrode hard deny", raw)
			}
		}
	}
	for _, raw := range []string{"8.8.8.8", "2606:4700:4700::1111", "::ffff:8.8.4.4"} {
		if !d.permits(netip.MustParseAddr(raw), 443, false) {
			t.Error("rejected public IP", raw)
		}
	}
	ap := netip.MustParseAddrPort("10.0.0.2:3000")
	d.trusted = []netip.AddrPort{ap}
	if !d.permits(ap.Addr(), 3000, true) || d.permits(ap.Addr(), 3001, true) || d.permits(ap.Addr(), 3000, false) {
		t.Fatal("trust scope")
	}
}

func TestPinnedDial(t *testing.T) {
	var calls, dials int
	d := destinations{lookup: func(context.Context, string, string) ([]netip.Addr, error) {
		calls++
		public := netip.MustParseAddr("8.8.8.8")
		if calls == 1 {
			return []netip.Addr{public}, nil
		}
		if calls == 2 {
			return []netip.Addr{public, netip.MustParseAddr("127.0.0.1")}, nil
		}
		return nil, errors.New("sensitive")
	}, dial: func(_ context.Context, network, address string) (net.Conn, error) {
		dials++
		if address != "8.8.8.8:443" || network != "tcp" {
			t.Error("unvalidated dial", address)
		}
		return nil, nil
	}}
	for i, want := range []error{nil, errPolicy, errDNS} {
		_, err := d.dialContext(t.Context(), "tcp", "example.org:443")
		if err != want || calls != i+1 || dials != 1 {
			t.Fatal("DNS or dial mismatch", i)
		}
	}
}

func localHTTP(t *testing.T, s *httptest.Server) *HTTPExecutor {
	t.Helper()
	t.Cleanup(s.Close)
	e := NewHTTPExecutor(2, []netip.AddrPort{netip.MustParseAddrPort(s.Listener.Addr().String())})
	t.Cleanup(e.Close)
	return e
}

func TestHTTPRequest(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/"+r.Method || r.Header.Get("X-ChronoMesh-Job-ID") != "id" || r.Header.Get("X-ChronoMesh-Attempt") != "1" || r.UserAgent() != "ChronoMesh/1" || r.Header.Get("Authorization") != "" {
			t.Error("headers or method")
		}
		for _, values := range r.Header {
			if strings.Contains(strings.Join(values, ""), "SECRET") {
				t.Error("secret in header")
			}
		}
		if r.Method == "HEAD" || r.Method == "GET" {
			if len(b) != 0 || r.Header.Get("Content-Type") != "" {
				t.Error("unexpected body")
			}
		} else if string(b) != string(testClaim().Payload) || r.Header.Get("Content-Type") != "application/json" {
			t.Error("wrong payload")
		}
		w.WriteHeader(204)
	}))
	e := localHTTP(t, s)
	if e.client.Transport.(*http.Transport).Proxy != nil {
		t.Fatal("proxy enabled")
	}
	for _, method := range []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		c := testClaim()
		c.Method, c.TargetURL = method, s.URL+"/"+method
		if got := e.Execute(t.Context(), c); got.Failure != "" || got.HTTPStatus != 204 {
			t.Error(method, got.Failure)
		}
	}
}

func TestHTTPResponses(t *testing.T) {
	var redirected atomic.Bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/forbidden", 302)
		case "/forbidden":
			redirected.Store(true)
		case "/bad":
			http.Error(w, "bad", 400)
		case "/busy":
			http.Error(w, "busy", 503)
		case "/binary":
			w.Write([]byte{'a', 0, 255, 'b'})
		case "/large":
			io.WriteString(w, strings.Repeat("x", 8191)+"界"+strings.Repeat("x", 100000))
		case "/short":
			w.Header().Set("Content-Length", "100")
			io.WriteString(w, "partial")
		case "/headers", "/stream":
			if r.URL.Path == "/stream" {
				io.WriteString(w, "partial")
				w.(http.Flusher).Flush()
			}
			<-r.Context().Done()
		default:
			io.WriteString(w, "ok")
		}
	}))
	e := localHTTP(t, s)
	for _, tc := range []struct {
		path    string
		code    int
		failure job.Failure
		body    string
	}{
		{"/", 200, "", "ok"}, {"/bad", 400, job.HTTPStatus, "bad\n"}, {"/busy", 503, job.HTTPStatus, "busy\n"},
		{"/redirect", 302, job.HTTPStatus, ""}, {"/binary", 200, "", "a??b"}, {"/large", 200, "", strings.Repeat("x", 8191) + "?"},
		{"/short", 200, job.ResponseRead, "partial"}, {"/headers", 0, job.Timeout, ""}, {"/stream", 200, job.Timeout, "partial"},
	} {
		c := testClaim()
		c.TargetURL = s.URL + tc.path
		c.TimeoutMS = 500
		got := e.Execute(t.Context(), c)
		if !got.Valid() || got.Failure != tc.failure || got.HTTPStatus != tc.code || !utf8.ValidString(got.Response) || got.Response != tc.body {
			t.Errorf("%s status %d failure %s bytes %d", tc.path, got.HTTPStatus, got.Failure, len(got.Response))
		}
	}
	if redirected.Load() {
		t.Fatal("followed redirect")
	}
}

func TestHTTPErrors(t *testing.T) {
	s := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("accepted untrusted TLS") }))
	e := localHTTP(t, s)
	c := testClaim()
	c.TargetURL = s.URL
	if got := e.Execute(t.Context(), c); got.Failure != job.TLS {
		t.Error("certificate verification", got.Failure)
	}
	s.Close()
	if got := e.Execute(t.Context(), c); got.Failure != job.Connection {
		t.Error("connection", got.Failure)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got := e.Execute(ctx, c); got.Failure != job.Interrupted {
		t.Error("cancellation", got.Failure)
	}
	denied := NewHTTPExecutor(1, nil)
	defer denied.Close()
	if got := denied.Execute(t.Context(), c); got.Failure != job.NetworkPolicy {
		t.Error("loopback", got.Failure)
	}
	c.TargetURL = "http://user:password@localhost"
	if got := e.Execute(t.Context(), c); got.Failure != job.InvalidTask {
		t.Error("credentials")
	}
}

type badBody struct{ closed bool }

func (b *badBody) Read([]byte) (int, error) { return 0, errors.New("SECRET") }
func (b *badBody) Close() error             { b.closed = true; return nil }
func (b *badBody) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: b}, nil
}

func TestPinnedTLSName(t *testing.T) {
	// Trust only this server's test certificate, which covers example.com.
	// Replace just the resolver and last connection hop. No external traffic.
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "example.com" || r.TLS.ServerName != "example.com" {
			t.Error("lost original HTTP or TLS identity")
		}
		w.WriteHeader(204)
	}))
	e := localHTTP(t, s)
	transport := e.client.Transport.(*http.Transport)
	transport.TLSClientConfig = s.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	policy := destinations{
		lookup: func(_ context.Context, _, host string) ([]netip.Addr, error) {
			if host != "example.com" {
				t.Error("unexpected lookup")
			}
			return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
		},
		dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			if address != "8.8.8.8:443" {
				t.Error("not pinned")
			}
			return (&net.Dialer{}).DialContext(ctx, network, s.Listener.Addr().String())
		},
	}
	transport.DialContext = policy.dialContext
	c := testClaim()
	c.TargetURL = "https://example.com/test"
	if got := e.Execute(t.Context(), c); got.HTTPStatus != 204 || got.Failure != "" {
		t.Error("TLS dispatch failed", got.Failure)
	}
}

func TestHTTPClosesBody(t *testing.T) {
	b := new(badBody)
	e := HTTPExecutor{client: &http.Client{Transport: b}}
	got := e.Execute(t.Context(), testClaim())
	if !b.closed || got.Failure != job.ResponseRead || got.Response != "" {
		t.Fatal("body handling")
	}
}
