package observability

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func scrape(m *Metrics) string {
	w := httptest.NewRecorder()
	m.handler(context.Background(), nil).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	return w.Body.String()
}

func TestMetricsHTTP(t *testing.T) {
	a, b := New(nil), New(nil)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if From(r.Context()) != a || testutil.ToFloat64(a.Inflight) < 1 {
			t.Error("missing registry or in flight")
		}
		http.Error(w, "bad", 400)
	})
	h := a.HTTP(mux)
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			for _, x := range []struct {
				method, path string
				code         int
			}{{"GET", "/api/v1/jobs/", 400}, {fmt.Sprintf("SECRET%d", i), "/missing/", 404}} {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(x.method, fmt.Sprintf("%sSECRET%d", x.path, i), nil))
				if w.Code != x.code {
					t.Error(w.Code)
				}
			}
		})
	}
	wg.Wait()
	body := scrape(a)
	for _, s := range []string{"# TYPE chronomesh_http_requests_total counter", "# TYPE chronomesh_http_requests_in_flight gauge", "# TYPE chronomesh_http_request_duration_seconds histogram", `chronomesh_http_request_duration_seconds_count{method="GET",route="/api/v1/jobs/{id}"} 100`, `chronomesh_http_requests_total{class="4xx",method="OTHER",route="unknown"} 100`} {
		if !strings.Contains(body, s) {
			t.Error(s)
		}
	}
	if strings.Contains(body, "SECRET") || testutil.CollectAndCount(a.HTTPRequests) != 2 || testutil.CollectAndCount(b.HTTPRequests) != 0 || testutil.ToFloat64(a.Inflight) != 0 {
		t.Fatal("registry leak, unbounded series or gauge leak")
	}
}

func TestMetricsSnapshot(t *testing.T) {
	m := New(nil)
	fail := true
	s := &snapshot{metrics: m, timeout: time.Second, read: func(ctx context.Context) (sample, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("no deadline")
		}
		if fail {
			return sample{}, errors.New("offline")
		}
		return sample{eligible: 8}, nil
	}}
	m.Registry.MustRegister(s)
	s.refresh(t.Context())
	if strings.Contains(scrape(m), "chronomesh_jobs_by_status") {
		t.Fatal("misleading initial zero")
	}
	fail = false
	s.refresh(t.Context())
	first := s.value.Load()
	if first.success != 1 || first.last.IsZero() {
		t.Fatal(first)
	}
	fail = true
	s.refresh(t.Context())
	if v := s.value.Load(); v.last != first.last || v.success != 0 || v.eligible != 8 || !strings.Contains(scrape(m), "chronomesh_eligible_pending_jobs 8") {
		t.Fatal(v)
	}
	ctx, stop := context.WithCancel(t.Context())
	s.read = func(c context.Context) (sample, error) { stop(); <-c.Done(); return sample{}, c.Err() }
	s.run(ctx, time.Hour)
}

func TestMetricsListener(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	log := slog.New(slog.DiscardHandler)
	disabled, join, err := Start(ctx, "", nil, 0, 0, time.Second, log)
	if err != nil || From(disabled) != nil {
		t.Fatal("disabled")
	}
	join()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if _, _, err := Start(ctx, addr, nil, 0, 0, time.Second, log); err == nil {
		t.Fatal("port conflict ignored")
	}
	ln.Close()
	running, join, err := Start(ctx, addr, nil, 0, 0, time.Second, log)
	if err != nil {
		t.Fatal(err)
	}
	defer join()
	res, err := http.Get("http://" + addr + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	offline := false
	h := From(running).handler(running, func(c context.Context) error {
		if _, ok := c.Deadline(); !ok {
			t.Fatal("unbounded health check")
		}
		if offline {
			return errors.New("SECRET")
		}
		return nil
	})
	check := func(code int) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
		if w.Code != code || strings.Contains(w.Body.String(), "SECRET") {
			t.Fatal(w)
		}
	}
	check(503)
	Ready(running)
	check(200)
	offline = true
	check(503)
	offline = false
	cancel()
	check(503)
	join()
	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
}
