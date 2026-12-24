package observability

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Start binds the operational listener. Call Ready after role initialization
// and run the returned join before pool.Close.
func Start(parent context.Context, addr string, pool *pgxpool.Pool, interval, timeout, shutdown time.Duration, log *slog.Logger) (context.Context, func(), error) {
	if addr == "" {
		return parent, func() {}, nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return parent, nil, err
	}
	m := New(pool)
	ctx, cancel := context.WithCancel(With(parent, m))
	var snapshotDone chan struct{}
	if interval > 0 {
		s := &snapshot{metrics: m, timeout: timeout, read: func(c context.Context) (sample, error) { return readSnapshot(c, pool) }}
		m.Registry.MustRegister(s)
		snapshotDone = make(chan struct{})
		go func() { defer close(snapshotDone); s.run(ctx, interval) }()
	}
	server := &http.Server{Handler: m.handler(ctx, pool.Ping), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("observability listener stopped", "operation", "serve", "outcome", "error")
		}
	}()
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		<-ctx.Done()
		limit, stop := context.WithTimeout(context.Background(), min(shutdown, 2*time.Second))
		defer stop()
		log.Info("shutdown", "phase", "draining")
		if server.Shutdown(limit) != nil {
			server.Close()
		}
		<-done
		if snapshotDone != nil {
			<-snapshotDone
		}
	}()
	log.Info("operational listener started", "address", ln.Addr().String())
	return ctx, func() { cancel(); <-joined }, nil
}

func (m *Metrics) handler(ctx context.Context, ping func(context.Context) error) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{MaxRequestsInFlight: 4, Timeout: 4 * time.Second}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		check, stop := context.WithTimeout(r.Context(), 2*time.Second)
		defer stop()
		interrupt := context.AfterFunc(ctx, stop)
		defer interrupt()
		if !m.initialized.Load() || ctx.Err() != nil || ping(check) != nil || check.Err() != nil || ctx.Err() != nil {
			http.Error(w, "unavailable", 503)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}
