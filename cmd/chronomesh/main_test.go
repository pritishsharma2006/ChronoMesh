package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestReadinessUnavailable(t *testing.T) {
	w := httptest.NewRecorder()
	readiness(func(ctx context.Context) error {
		if d, ok := ctx.Deadline(); !ok || time.Until(d) > 2*time.Second {
			t.Fatal("missing ping deadline")
		}
		return errors.New("secret")
	})(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != 503 || w.Header().Get("Content-Type") != "application/json" || strings.TrimSpace(w.Body.String()) != `{"status":"unavailable"}` {
		t.Fatal("unexpected outage response")
	}
}

func TestServe(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, ln, 2*time.Second, func(context.Context) error { return nil }, http.NotFoundHandler())
	}()
	client := http.Client{Timeout: 3 * time.Second}
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GET", "/healthz", 200}, {"GET", "/readyz", 200}, {"POST", "/readyz", 405}, {"POST", "/healthz", 405}, {"GET", "/unknown", 404},
	} {
		req, err := http.NewRequest(tc.method, "http://"+ln.Addr().String()+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != tc.status {
			t.Fatalf("%s %s: %d, %v", tc.method, tc.path, res.StatusCode, err)
		}
		if tc.status == 405 && (res.Header.Get("Allow") != "GET, HEAD" || res.Header.Get("Content-Type") != "application/json") {
			t.Errorf("invalid method response for %s", tc.path)
		}
		if tc.status == 200 && (res.Header.Get("Content-Type") != "application/json" || strings.TrimSpace(string(body)) != `{"status":"ok"}`) {
			t.Errorf("unexpected health response: %s", body)
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown timed out")
	}
}
