package notify

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/testredis"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
)

type fakeClient struct {
	send func(context.Context, string, any) error
}

func (f fakeClient) Publish(ctx context.Context, ch string, body any) *redis.IntCmd {
	return redis.NewIntResult(0, f.send(ctx, ch, body))
}

func (fakeClient) Close() error { return nil }

func TestPublisher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		calls := 0
		p := Publisher{channel: "queue", log: log, timeout: 500 * time.Millisecond}
		p.client = fakeClient{func(ctx context.Context, ch string, message any) error {
			calls++
			if ch != "queue" || message != `{"version":1,"type":"jobs_available"}` {
				t.Fatal("unexpected message")
			}
			switch calls {
			case 1:
				<-ctx.Done()
				return ctx.Err()
			case 2:
				return errors.New("redis://user:secret@host")
			}
			return nil
		}}
		start := time.Now()
		for range 3 {
			p.Publish(t.Context())
		}
		if calls != 3 || time.Since(start) != p.timeout || strings.Contains(logs.String(), "secret") || strings.Count(logs.String(), "WARN") != 1 || !strings.Contains(logs.String(), "restored") {
			t.Fatal("deadline, failure isolation or transition logging")
		}
	})
}

func TestDisabled(t *testing.T) {
	cfg := config.Config{RedisURL: "deliberately invalid"}
	log := slog.New(slog.DiscardHandler)
	p, err := NewPublisher(cfg, log)
	if err != nil || p.client != nil {
		t.Fatal("created disabled publisher client")
	}
	p.Publish(t.Context())
	p.Close()
	s, err := Subscribe(t.Context(), cfg, log)
	if err != nil || s.Wakeups() != nil || s.done != nil {
		t.Fatal("started disabled subscriber")
	}
	s.Close()
}

func TestSignalCoalescing(t *testing.T) {
	s := Subscription{wake: make(chan struct{}, 1)}
	for _, msg := range []any{
		&redis.Pong{}, &redis.Message{Channel: "other", Payload: signal},
		&redis.Message{Channel: "jobs", Payload: "malformed"},
		&redis.Message{Channel: "jobs", Payload: `{"version":2,"type":"jobs_available"}`},
		&redis.Message{Channel: "jobs", Payload: strings.Repeat("x", 65536)},
	} {
		s.receive("jobs", msg)
	}
	if len(s.wake) != 0 {
		t.Fatal("unexpected payload woke worker")
	}
	for range 10000 {
		s.receive("jobs", &redis.Message{Channel: "jobs", Payload: signal})
	}
	if len(s.wake) != 1 {
		t.Fatal("expected one pending wakeup")
	}
}

func waitWake(t *testing.T, s *Subscription) {
	t.Helper()
	select {
	case <-s.Wakeups():
	case <-time.After(5 * time.Second):
		t.Fatal("missing acknowledged subscription or notification")
	}
}

func TestRedisBroadcast(t *testing.T) {
	l := testredis.Isolated(t)
	cfg := l.Config
	log := slog.New(slog.DiscardHandler)
	p, err := NewPublisher(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var subs []*Subscription
	for range 2 {
		s, err := Subscribe(t.Context(), cfg, log)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		waitWake(t, s)
		subs = append(subs, s)
	}
	// Use a separate Pub/Sub connection as a protocol-level delivery barrier.
	client := p.client.(*redis.Client)
	sub := client.Subscribe(t.Context(), cfg.RedisNotificationChannel)
	defer sub.Close()
	if _, err := sub.ReceiveTimeout(t.Context(), time.Second); err != nil {
		t.Fatal("observer not ready")
	}
	for _, raw := range []string{"garbage", `{"version":2,"type":"jobs_available"}`, strings.Repeat("x", 65536)} {
		if client.Publish(t.Context(), cfg.RedisNotificationChannel, raw).Err() != nil {
			t.Fatal("malformed fixture")
		}
	}
	p.Publish(t.Context())
	for i := range 4 {
		msg, err := sub.ReceiveTimeout(t.Context(), time.Second)
		if err != nil || i == 3 && msg.(*redis.Message).Payload != signal {
			t.Fatal("missing publication")
		}
	}
	for _, s := range subs {
		waitWake(t, s)
	}
}

func TestRedisReconnect(t *testing.T) {
	l := testredis.Isolated(t)
	l.SetOnline(false)
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	m := observability.New(nil)
	ctx := observability.With(t.Context(), m)
	s, err := Subscribe(ctx, l.Config, log)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	p, err := NewPublisher(l.Config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	p.Publish(ctx)
	if !p.failed.Load() {
		t.Fatal("expected publisher outage")
	}
	l.SetOnline(true)
	waitWake(t, s)
	p.Publish(ctx)
	waitWake(t, s)
	l.SetOnline(false)
	l.SetOnline(true)
	waitWake(t, s)
	p.Publish(ctx)
	waitWake(t, s)
	s.Close()
	value := testutil.ToFloat64
	if value(m.Published.WithLabelValues("error")) != 1 || value(m.Published.WithLabelValues("success")) != 2 || value(m.Received.WithLabelValues("valid")) != 2 || value(m.Connected) != 0 || value(m.Reconnections) < 1 {
		t.Fatal("notification accounting")
	}
	if !strings.Contains(logs.String(), "re-established") || strings.Contains(logs.String(), l.Config.RedisURL) {
		t.Fatal("missing or unsafe reconnect logs")
	}
}

type disconnected struct {
	slog.Handler
	event chan struct{}
}

func (l disconnected) WithAttrs(attrs []slog.Attr) slog.Handler {
	l.Handler = l.Handler.WithAttrs(attrs)
	return l
}

func (l disconnected) Handle(_ context.Context, r slog.Record) error {
	if r.Message == "Redis subscription unavailable" {
		select {
		case l.event <- struct{}{}:
		default:
		}
	}
	return nil
}

func TestRedisShutdownDuringReconnect(t *testing.T) {
	l := testredis.Isolated(t)
	l.SetOnline(false)
	h := disconnected{slog.NewTextHandler(&bytes.Buffer{}, nil), make(chan struct{}, 1)}
	s, err := Subscribe(t.Context(), l.Config, slog.New(h))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	select {
	case <-h.event:
	case <-time.After(3 * time.Second):
		t.Fatal("no outage transition")
	}
	s.Close()
	l.SetOnline(true)
	select {
	case <-s.done:
	default:
		t.Fatal("still reconnecting")
	}
}
