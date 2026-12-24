package config

import (
	"log/slog"
	"net/netip"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

type env map[string]string

func (e env) lookup(k string) (string, bool) { v, ok := e[k]; return v, ok }

func TestValid(t *testing.T) {
	defaults := Config{
		APIMetricsAddr: "127.0.0.1:9091", SchedulerMetricsAddr: "127.0.0.1:9092", WorkerMetricsAddr: "127.0.0.1:9093", SnapshotInterval: 15 * time.Second, SnapshotTimeout: 2 * time.Second,
		RedisNotificationsEnabled: true, RedisNotificationChannel: "chronomesh:v1:jobs:available", RedisOperationTimeout: 500 * time.Millisecond,
		SchedulerBatchSize: 100, RecoveryBatchSize: 100, SchedulerPollInterval: time.Second, SchedulerOperationTimeout: 10 * time.Second,
		DBMaxConns: 10, DBStartupTimeout: 15 * time.Second,
		AppEnv: "development", HTTPAddr: "127.0.0.1:8080", LogLevel: slog.LevelInfo,
		DatabaseURL: "postgres://chronomesh:chronomesh_dev@127.0.0.1:5433/chronomesh?sslmode=disable",
		RedisURL:    "redis://127.0.0.1:6380/0", WorkerConcurrency: 4,
		PollInterval: time.Second, LeaseDuration: 30 * time.Second, HeartbeatInterval: 10 * time.Second, HeartbeatOperationTimeout: 2 * time.Second,
		JobTimeout: 5 * time.Minute, ShutdownTimeout: 10 * time.Second,
	}
	custom := Config{
		APIMetricsAddr: "127.0.0.1:9091", SchedulerMetricsAddr: "127.0.0.1:9092", WorkerMetricsAddr: "127.0.0.1:9093", SnapshotInterval: 15 * time.Second, SnapshotTimeout: 2 * time.Second,
		RedisNotificationChannel: "test_1:queue.v1", RedisOperationTimeout: 10 * time.Millisecond,
		SchedulerBatchSize: 1000, RecoveryBatchSize: 1, SchedulerPollInterval: 10 * time.Millisecond, SchedulerOperationTimeout: 5 * time.Minute,
		DBMaxConns: 1, DBStartupTimeout: time.Minute,
		AppEnv: "test", HTTPAddr: "[::1]:65535", LogLevel: slog.LevelDebug,
		DatabaseURL: "postgresql://user:p%40ss@[::1]/db", RedisURL: "rediss://cache/2",
		WorkerID: "worker-1", WorkerAllowlist: []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:8000"), netip.MustParseAddrPort("[::1]:8080")},
		WorkerConcurrency: 1, PollInterval: time.Millisecond, LeaseDuration: 103 * time.Millisecond, HeartbeatInterval: time.Millisecond, HeartbeatOperationTimeout: time.Millisecond,
		JobTimeout: 90 * time.Second, ShutdownTimeout: time.Minute,
	}
	for _, tc := range []struct {
		name   string
		values env
		want   Config
	}{
		{"defaults", nil, defaults},
		{"overrides", env{"RECOVERY_BATCH_SIZE": "1", "SCHEDULER_BATCH_SIZE": "1000", "SCHEDULER_POLL_INTERVAL": "10ms", "SCHEDULER_OPERATION_TIMEOUT": "5m", "DB_MAX_CONNS": "1", "DB_STARTUP_TIMEOUT": "1m", "APP_ENV": "test", "HTTP_ADDR": "[::1]:65535", "LOG_LEVEL": "DEBUG",
			"DATABASE_URL": custom.DatabaseURL, "REDIS_URL": custom.RedisURL, "REDIS_NOTIFICATIONS_ENABLED": "false", "REDIS_NOTIFICATION_CHANNEL": "test_1:queue.v1", "REDIS_OPERATION_TIMEOUT": "10ms", "WORKER_CONCURRENCY": "1", "WORKER_ID": "worker-1", "WORKER_ALLOWLIST": "127.0.0.1:8000, [::1]:8080",
			"POLL_INTERVAL": "1ms", "LEASE_DURATION": "103ms", "HEARTBEAT_OPERATION_TIMEOUT": "1ms", "HEARTBEAT_INTERVAL": "1ms", "JOB_TIMEOUT": "1m30s", "SHUTDOWN_TIMEOUT": "60s"}, custom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := load(tc.values.lookup)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("unexpected configuration or error: %v", err)
			}
		})
	}
	for name, level := range map[string]slog.Level{"Warn": slog.LevelWarn, "error": slog.LevelError, "info": slog.LevelInfo} {
		got, err := load(env{"LOG_LEVEL": name}.lookup)
		if err != nil || got.LogLevel != level {
			t.Errorf("level %s: got %v, %v", name, got.LogLevel, err)
		}
	}
}

func TestInvalid(t *testing.T) {
	cases := map[string][]string{
		"RECOVERY_BATCH_SIZE":         {"", "0", "-1", "1001", "x"},
		"SCHEDULER_BATCH_SIZE":        {"", "0", "-1", "1001", "x"},
		"SCHEDULER_POLL_INTERVAL":     {"1ms", "1h1s"},
		"SCHEDULER_OPERATION_TIMEOUT": {"9ms", "5m1s"},
		"LEASE_DURATION":              {"2ns", "10s1ns", "24h1ms"},
		"JOB_TIMEOUT":                 {"1ns", "1.5ms", "24h1ms"},
		"DB_MAX_CONNS":                {"", "0", "-1", "1001", "abc"}, "APP_ENV": {"", " "}, "HTTP_ADDR": {"localhost", ":0", ":65536", ":http", "bad host:80"},
		"LOG_LEVEL":                   {"", "trace", "INFO+1"},
		"DATABASE_URL":                {"", "postgres:///db", "mysql://db", "postgres://u:secret%xx@db/db", "postgres://db:65536", "postgres://db?x=%xx", "postgres://db/#fragment"},
		"REDIS_NOTIFICATIONS_ENABLED": {"", "yes", "0"},
		"REDIS_NOTIFICATION_CHANNEL":  {"", "*", "space here", "\n", strings.Repeat("a", 129)},
		"REDIS_OPERATION_TIMEOUT":     {"9ms", "5s1ms"},
		"REDIS_URL":                   {"redis://cache?pool_size=900", "http://cache", "redis://:6379", "redis://cache:", "redis://cache:0", "redis://cache/-1", "redis://u:secret@cache:bad", "redis://cache/1/2"},
		"WORKER_ID":                   {"", " space", "a\nb", strings.Repeat("x", 129)},
		"WORKER_ALLOWLIST":            {"", "localhost:80", "[::1]:0", "*", "127.0.0.0/8", "127.0.0.1", "[fe80::1%en0]:80", strings.Repeat("127.0.0.1:80,", 64) + "127.0.0.1:80"},
		"POLL_INTERVAL":               {"1ns", "2h"},
		"WORKER_CONCURRENCY":          {"101", "", "-1", "0", "1.2", "9999999999999999999999"},
		"HEARTBEAT_INTERVAL":          {"30s", "31s", "26s", "1ns", "1.5ms"},
		"HEARTBEAT_OPERATION_TIMEOUT": {"0s", "1ns", "10s1ms", "bad"},
	}
	for _, k := range []string{"REDIS_OPERATION_TIMEOUT", "SCHEDULER_POLL_INTERVAL", "SCHEDULER_OPERATION_TIMEOUT", "DB_STARTUP_TIMEOUT", "POLL_INTERVAL", "LEASE_DURATION", "HEARTBEAT_INTERVAL", "JOB_TIMEOUT", "SHUTDOWN_TIMEOUT"} {
		cases[k] = append(cases[k], "", "0s", "-1s", "10", "999999999999h")
	}
	for key, values := range cases {
		for i, value := range values {
			t.Run(key+"/"+strconv.Itoa(i), func(t *testing.T) {
				_, err := load(env{key: value}.lookup)
				if err == nil || !strings.Contains(err.Error(), key) || strings.Contains(err.Error(), "secret") {
					t.Fatal("missing, misleading or unsafe error")
				}
			})
		}
	}
}
