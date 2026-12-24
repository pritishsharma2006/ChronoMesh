package notify

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/redis/go-redis/v9"
)

type Subscription struct {
	metrics *observability.Metrics
	wake    chan struct{}
	done    chan struct{}
	stop    context.CancelFunc
}

// Wakeups is nil when disabled. Never close the channel: a closed channel
// would continuously wake the dispatcher.
func (s *Subscription) Wakeups() <-chan struct{} { return s.wake }

func (s *Subscription) Close() {
	if s.stop != nil {
		s.stop()
		<-s.done
	}
}

func (s *Subscription) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Subscribe returns without waiting for Redis. The first acknowledged
// subscription and each new subscription request a catch-up scan.
func Subscribe(parent context.Context, cfg config.Config, log *slog.Logger) (*Subscription, error) {
	client, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	if client == nil {
		return &Subscription{}, nil
	}
	ctx, stop := context.WithCancel(parent)
	s := &Subscription{metrics: observability.From(parent), wake: make(chan struct{}, 1), done: make(chan struct{}), stop: stop}
	go func() {
		defer close(s.done)
		defer client.Close()
		s.run(ctx, client, cfg, log.With("operation", "subscribe", "worker_id", cfg.WorkerID))
	}()
	return s, nil
}

func (s *Subscription) run(ctx context.Context, client *redis.Client, cfg config.Config, log *slog.Logger) {
	const initial = 250 * time.Millisecond
	delay := initial
	var offline, everConnected bool
	for ctx.Err() == nil {
		sub := client.Subscribe(ctx)
		connected := s.listen(ctx, sub, cfg, func() {
			if s.metrics != nil {
				s.metrics.Connected.Set(1)
				if everConnected {
					s.metrics.Reconnections.Inc()
				}
			}
			state := "established"
			if everConnected {
				state = "re-established"
			}
			log.Info("Redis subscription ready", "state", state)
			everConnected = true
			offline = false
			s.signal()
		})
		if s.metrics != nil {
			s.metrics.Connected.Set(0)
		}
		if ctx.Err() != nil {
			return
		}
		if connected {
			delay = initial
		}
		if !offline {
			log.Warn("Redis subscription unavailable", "state", "polling fallback", "failure", "disconnected")
			offline = true
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(10*time.Second, delay*2)
	}
}

func (s *Subscription) receive(channel string, msg any) {
	if m, ok := msg.(*redis.Message); ok {
		outcome := "ignored"
		if m.Channel == channel && m.Payload == signal {
			outcome = "valid"
			s.signal()
		}
		if s.metrics != nil {
			s.metrics.Received.WithLabelValues(outcome).Inc()
		}
	}
}

// Each session owns one socket. Closing it interrupts even an idle read.
// Use the low-level API to distinguish SUBSCRIBE acknowledgements from data.
func (s *Subscription) listen(ctx context.Context, sub *redis.PubSub, cfg config.Config, ready func()) bool {
	interrupt := context.AfterFunc(ctx, func() { sub.Close() })
	defer func() { interrupt(); sub.Close() }()
	timeout := cfg.RedisOperationTimeout
	setup, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	channel := cfg.RedisNotificationChannel
	if err := sub.Subscribe(setup, channel); err != nil {
		return false
	}
	reply, err := sub.ReceiveTimeout(setup, timeout)
	ack, ok := reply.(*redis.Subscription)
	if err != nil || !ok || ack.Kind != "subscribe" || ack.Channel != channel || setup.Err() != nil {
		return false
	}
	cancel()
	ready()
	for ctx.Err() == nil {
		msg, err := sub.ReceiveTimeout(ctx, 30*time.Second)
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() && ctx.Err() == nil {
			// Distinguish a quiet channel from a half-open TCP connection.
			if sub.Ping(ctx) != nil {
				return true
			}
			msg, err = sub.ReceiveTimeout(ctx, timeout)
		}
		if err != nil {
			return true
		}
		s.receive(channel, msg)
	}
	return true
}
