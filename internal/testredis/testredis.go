// Package testredis gives each integration test a unique channel and a
// switchable loopback connection to Redis. Tests never reset the server.
package testredis

import (
	"crypto/rand"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/config"
	"github.com/redis/go-redis/v9"
)

type Link struct {
	Config  config.Config
	mu      sync.Mutex
	online  bool
	sockets map[net.Conn]struct{}
}

func Isolated(t *testing.T) *Link {
	t.Helper()
	raw := os.Getenv("TEST_REDIS_URL")
	if raw == "" {
		t.Skip("set TEST_REDIS_URL for Redis integration tests")
	}
	opt, err := redis.ParseURL(raw)
	if err != nil {
		t.Fatal("invalid test Redis URL")
	}
	endpoint, err := netip.ParseAddrPort(opt.Addr)
	if err != nil || !endpoint.Addr().IsLoopback() || raw != "redis://"+endpoint.String()+"/0" {
		t.Fatal("expected isolated redis://loopback-IP:port/0")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("test listener")
	}
	l := &Link{online: true, sockets: make(map[net.Conn]struct{}), Config: config.Config{
		RedisURL: "redis://" + ln.Addr().String() + "/0", RedisNotificationsEnabled: true,
		RedisNotificationChannel: "cm:test:" + rand.Text(), RedisOperationTimeout: 500 * time.Millisecond,
	}}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			downstream, err := ln.Accept()
			if err != nil {
				return
			}
			l.mu.Lock()
			if !l.online {
				l.mu.Unlock()
				downstream.Close()
				continue
			}
			upstream, err := net.DialTimeout("tcp", opt.Addr, time.Second)
			if err != nil {
				l.mu.Unlock()
				downstream.Close()
				continue
			}
			l.sockets[downstream] = struct{}{}
			l.sockets[upstream] = struct{}{}
			l.mu.Unlock()
			forward := func(to, from net.Conn) {
				io.Copy(to, from)
				from.Close()
				to.Close()
				l.mu.Lock()
				delete(l.sockets, from)
				delete(l.sockets, to)
				l.mu.Unlock()
			}
			wg.Go(func() { forward(downstream, upstream) })
			wg.Go(func() { forward(upstream, downstream) })
		}
	})
	t.Cleanup(func() { ln.Close(); l.SetOnline(false); wg.Wait() })
	return l
}

func (l *Link) SetOnline(online bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.online = online
	if !online {
		for conn := range l.sockets {
			conn.Close()
		}
	}
}
