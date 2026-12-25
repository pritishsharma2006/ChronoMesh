package postgres

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

func TestPoolCloseShutdownBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		started := make(chan struct{})
		finish := make(chan struct{})
		closeAtExit := CloseAtExit(ctx, func() { close(started); <-finish }, 5*time.Second, slog.New(slog.DiscardHandler))
		start := time.Now()
		stop()
		time.Sleep(4 * time.Second)
		select {
		case <-started:
			t.Fatal("closed before dependencies drained")
		default:
		}
		returned := make(chan struct{})
		go func() { closeAtExit(); close(returned) }()
		<-started
		synctest.Wait()
		select {
		case <-returned:
			t.Fatal("did not wait for normal cleanup")
		default:
		}
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case <-returned:
		default:
			t.Error("pool cleanup extended the shutdown deadline")
		}
		close(finish)
		<-returned
		if time.Since(start) != 5*time.Second {
			t.Error("shutdown budget reset")
		}
	})
}
