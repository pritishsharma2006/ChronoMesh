// Package notify broadcasts ephemeral hints. Only PostgreSQL can assign jobs.
package notify

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
)

const signal = `{"version":1,"type":"jobs_available"}`

// The client's default process-wide logger can print endpoints and raw errors.
// Use only sanitized application state transitions instead.
func init() { logging.Disable() }

func newClient(cfg config.Config) (*redis.Client, error) {
	if !cfg.RedisNotificationsEnabled {
		return nil, nil
	}
	opt, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return nil, errors.New("invalid REDIS_URL")
	}
	opt.Protocol = 2
	opt.DisableIdentity = true
	// A pooled publisher connection can be stale after an outage. One
	// retry within the same deadline is safe for a duplicate-tolerant hint.
	opt.MaxRetries = 1
	opt.MinRetryBackoff = 10 * time.Millisecond
	opt.MaxRetryBackoff = 10 * time.Millisecond
	opt.DialerRetries = 1
	opt.PoolSize = 4
	opt.MaxActiveConns = 4
	opt.ContextTimeoutEnabled = true
	opt.DialTimeout = cfg.RedisOperationTimeout
	opt.ReadTimeout = cfg.RedisOperationTimeout
	opt.WriteTimeout = cfg.RedisOperationTimeout
	opt.PoolTimeout = cfg.RedisOperationTimeout
	return redis.NewClient(opt), nil
}

type publisherClient interface {
	Publish(context.Context, string, interface{}) *redis.IntCmd
	Close() error
}

type Publisher struct {
	client  publisherClient
	log     *slog.Logger
	channel string
	timeout time.Duration
	failed  atomic.Bool
}

func NewPublisher(cfg config.Config, log *slog.Logger) (*Publisher, error) {
	client, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	p := &Publisher{log: log.With("operation", "publish"), channel: cfg.RedisNotificationChannel, timeout: cfg.RedisOperationTimeout}
	if client != nil {
		p.client = client
	}
	return p, nil
}

// Publish runs synchronously after commit. Never propagate failures to the
// database operation or enqueue background work for a failed notification.
func (p *Publisher) Publish(parent context.Context) {
	if p.client == nil || parent.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, p.timeout)
	defer cancel()
	err := p.client.Publish(ctx, p.channel, signal).Err()
	if m := observability.From(parent); m != nil {
		m.Published.WithLabelValues(observability.Outcome(err)).Inc()
	}
	if parent.Err() != nil {
		return
	}
	if err != nil {
		if !p.failed.Swap(true) {
			p.log.Warn("Redis publish failed", "state", "polling fallback", "failure", "redis_unavailable")
		}
	} else if p.failed.Swap(false) {
		p.log.Info("Redis publishing restored", "state", "available")
	}
}

func (p *Publisher) Close() {
	if p.client != nil {
		p.client.Close()
	}
}
