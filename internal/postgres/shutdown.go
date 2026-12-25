package postgres

import (
	"context"
	"log/slog"
	"time"
)

// CloseAtExit is for process entry points only. Register it immediately
// after Open and defer the returned function below all pool users. pgxpool
// Close has no context and can wait on driver cleanup after a lost connection.
// Limit that final wait to the time left since the shutdown signal. If it
// expires, process exit will release any sockets still owned by the driver.
func CloseAtExit(ctx context.Context, closePool func(), budget time.Duration, log *slog.Logger) func() {
	deadline := make(chan time.Time, 1)
	stop := context.AfterFunc(ctx, func() { deadline <- time.Now().Add(budget) })
	return func() {
		defer stop()
		done := make(chan struct{})
		go func() { defer close(done); closePool() }()
		select {
		case <-done:
			return
		case end := <-deadline:
			timer := time.NewTimer(time.Until(end))
			defer timer.Stop()
			select {
			case <-done:
			case <-timer.C:
				log.Warn("pool cleanup incomplete", "phase", "shutdown", "outcome", "timeout")
			}
		}
	}
}
