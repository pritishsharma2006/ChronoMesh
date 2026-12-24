package observability

import (
	"net/http"
	"strings"
	"time"
)

type response struct {
	http.ResponseWriter
	code int
}

func (w *response) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *response) WriteHeader(code int) {
	if w.code == 0 && (code >= 200 || code == 101) {
		w.code = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *response) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = 200
	}
	return w.ResponseWriter.Write(p)
}

func method(s string) string {
	switch s {
	case "GET", "POST", "HEAD", "PUT", "DELETE", "OPTIONS", "PATCH":
		return s
	}
	return "OTHER"
}

func route(pattern string) string {
	if _, path, ok := strings.Cut(pattern, " "); ok {
		pattern = path
	}
	switch pattern {
	case "/healthz", "/readyz", "/api/v1/jobs", "/api/v1/jobs/{id}", "/api/v1/jobs/{id}/attempts", "/api/v1/jobs/{id}/cancel",
		"/api/v1/dead-letter/jobs", "/api/v1/dead-letter/jobs/{id}", "/api/v1/dead-letter/jobs/{id}/replay",
		"/api/v1/schedules", "/api/v1/schedules/{id}", "/api/v1/schedules/{id}/disable":
		return pattern
	}
	return "unknown"
}

// HTTP wraps the outer public mux so redirects and unmatched requests count too.
// ServeMux assigns Pattern during dispatch, including nested API routes.
func (m *Metrics) HTTP(next http.Handler) http.Handler {
	if m == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		m.Inflight.Inc()
		defer m.Inflight.Dec()
		r = r.WithContext(With(r.Context(), m))
		out := &response{ResponseWriter: w}
		next.ServeHTTP(out, r)
		class := "2xx"
		if out.code >= 100 && out.code < 600 {
			class = []string{"", "1xx", "2xx", "3xx", "4xx", "5xx"}[out.code/100]
		}
		verb, path := method(r.Method), route(r.Pattern)
		m.HTTPRequests.WithLabelValues(verb, path, class).Inc()
		m.HTTPDuration.WithLabelValues(verb, path).Observe(time.Since(start).Seconds())
	})
}
