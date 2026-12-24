package config

import (
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
)

type Config struct {
	APIMetricsAddr            string
	SchedulerMetricsAddr      string
	WorkerMetricsAddr         string
	SnapshotInterval          time.Duration
	SnapshotTimeout           time.Duration
	SchedulerPollInterval     time.Duration
	SchedulerBatchSize        int
	RecoveryBatchSize         int
	SchedulerOperationTimeout time.Duration
	DBMaxConns                int32
	DBStartupTimeout          time.Duration
	AppEnv                    string
	HTTPAddr                  string
	LogLevel                  slog.Level
	DatabaseURL               string
	RedisURL                  string
	RedisNotificationsEnabled bool
	RedisNotificationChannel  string
	RedisOperationTimeout     time.Duration
	WorkerID                  string
	WorkerAllowlist           []netip.AddrPort
	WorkerConcurrency         int
	PollInterval              time.Duration
	LeaseDuration             time.Duration
	HeartbeatInterval         time.Duration
	HeartbeatOperationTimeout time.Duration
	JobTimeout                time.Duration
	ShutdownTimeout           time.Duration
}

var channelPattern = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)

func Load() (Config, error) { return load(os.LookupEnv) }

func load(lookup func(string) (string, bool)) (Config, error) {
	get := func(key, fallback string) string {
		if v, ok := lookup(key); ok {
			return v
		}
		return fallback
	}
	c := Config{
		AppEnv:      get("APP_ENV", "development"),
		HTTPAddr:    get("HTTP_ADDR", "127.0.0.1:8080"),
		DatabaseURL: get("DATABASE_URL", "postgres://chronomesh:chronomesh_dev@127.0.0.1:5433/chronomesh?sslmode=disable"),
		RedisURL:    get("REDIS_URL", "redis://127.0.0.1:6380/0"),
	}
	enabled := get("METRICS_ENABLED", "true")
	if enabled != "true" && enabled != "false" {
		return Config{}, fmt.Errorf("METRICS_ENABLED must be true or false")
	}
	for _, a := range []struct {
		key, def string
		dest     *string
	}{
		{"API_METRICS_ADDR", "127.0.0.1:9091", &c.APIMetricsAddr},
		{"SCHEDULER_METRICS_ADDR", "127.0.0.1:9092", &c.SchedulerMetricsAddr},
		{"WORKER_METRICS_ADDR", "127.0.0.1:9093", &c.WorkerMetricsAddr},
	} {
		addr, err := netip.ParseAddrPort(get(a.key, a.def))
		if err != nil || addr.Port() == 0 || addr.Addr().Zone() != "" {
			return Config{}, fmt.Errorf("%s requires explicit IP:port", a.key)
		}
		if enabled == "true" {
			*a.dest = addr.String()
		}
	}
	if strings.TrimSpace(c.AppEnv) == "" {
		return Config{}, fmt.Errorf("APP_ENV must not be blank")
	}
	host, port, err := net.SplitHostPort(c.HTTPAddr)
	if err != nil || !validPort(port) || strings.ContainsAny(host, " /?#@\\\t\r\n") || (strings.Contains(host, ":") && net.ParseIP(host) == nil) {
		return Config{}, fmt.Errorf("HTTP_ADDR must be a host:port address with port 1-65535")
	}
	switch strings.ToLower(get("LOG_LEVEL", "info")) {
	case "debug":
		c.LogLevel = slog.LevelDebug
	case "info":
		c.LogLevel = slog.LevelInfo
	case "warn":
		c.LogLevel = slog.LevelWarn
	case "error":
		c.LogLevel = slog.LevelError
	default:
		return Config{}, fmt.Errorf("LOG_LEVEL must be debug, info, warn or error")
	}
	if !validURL(c.DatabaseURL, "postgres", "postgresql") {
		return Config{}, fmt.Errorf("DATABASE_URL must be a valid postgres or postgresql URL with a host")
	}
	switch get("REDIS_NOTIFICATIONS_ENABLED", "true") {
	case "true":
		c.RedisNotificationsEnabled = true
	case "false":
	default:
		return Config{}, fmt.Errorf("REDIS_NOTIFICATIONS_ENABLED must be true or false")
	}
	c.RedisNotificationChannel = get("REDIS_NOTIFICATION_CHANNEL", "chronomesh:v1:jobs:available")
	if !channelPattern.MatchString(c.RedisNotificationChannel) {
		return Config{}, fmt.Errorf("REDIS_NOTIFICATION_CHANNEL requires 1–128 ASCII letters, digits or ._:-")
	}
	if !validURL(c.RedisURL, "redis", "rediss") || strings.Contains(c.RedisURL, "?") {
		return Config{}, fmt.Errorf("REDIS_URL must be a valid redis or rediss URL with a host and optional database number")
	}
	maxConns, err := strconv.ParseInt(get("DB_MAX_CONNS", "10"), 10, 32)
	if err != nil || maxConns < 1 || maxConns > 1000 {
		return Config{}, fmt.Errorf("DB_MAX_CONNS must be between 1 and 1000")
	}
	c.DBMaxConns = int32(maxConns)
	c.SchedulerBatchSize, err = strconv.Atoi(get("SCHEDULER_BATCH_SIZE", "100"))
	if err != nil || c.SchedulerBatchSize < 1 || c.SchedulerBatchSize > 1000 {
		return Config{}, fmt.Errorf("SCHEDULER_BATCH_SIZE must be between 1 and 1000")
	}
	c.RecoveryBatchSize, err = strconv.Atoi(get("RECOVERY_BATCH_SIZE", "100"))
	if err != nil || c.RecoveryBatchSize < 1 || c.RecoveryBatchSize > 1000 {
		return Config{}, fmt.Errorf("RECOVERY_BATCH_SIZE must be between 1 and 1000")
	}
	c.WorkerConcurrency, err = strconv.Atoi(get("WORKER_CONCURRENCY", "4"))
	if err != nil || c.WorkerConcurrency < 1 || c.WorkerConcurrency > 100 {
		return Config{}, fmt.Errorf("WORKER_CONCURRENCY must be between 1 and 100")
	}
	if id, ok := lookup("WORKER_ID"); ok {
		if !job.ValidWorkerID(id) {
			return Config{}, fmt.Errorf("invalid WORKER_ID")
		}
		c.WorkerID = id
	}
	if raw, ok := lookup("WORKER_ALLOWLIST"); ok {
		for entry := range strings.SplitSeq(raw, ",") {
			ap, err := netip.ParseAddrPort(strings.TrimSpace(entry))
			if err != nil || ap.Port() == 0 || ap.Addr().Zone() != "" || len(c.WorkerAllowlist) >= 64 {
				return Config{}, fmt.Errorf("WORKER_ALLOWLIST requires up to 64 exact IP:port pairs")
			}
			c.WorkerAllowlist = append(c.WorkerAllowlist, netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()))
		}
	}

	for _, field := range []struct {
		key, fallback string
		dest          *time.Duration
	}{
		{"METRICS_SNAPSHOT_INTERVAL", "15s", &c.SnapshotInterval},
		{"METRICS_SNAPSHOT_TIMEOUT", "2s", &c.SnapshotTimeout},
		{"DB_STARTUP_TIMEOUT", "15s", &c.DBStartupTimeout},
		{"REDIS_OPERATION_TIMEOUT", "500ms", &c.RedisOperationTimeout},
		{"SCHEDULER_POLL_INTERVAL", "1s", &c.SchedulerPollInterval},
		{"SCHEDULER_OPERATION_TIMEOUT", "10s", &c.SchedulerOperationTimeout},
		{"POLL_INTERVAL", "1s", &c.PollInterval},
		{"LEASE_DURATION", "30s", &c.LeaseDuration},
		{"HEARTBEAT_OPERATION_TIMEOUT", "2s", &c.HeartbeatOperationTimeout},
		{"HEARTBEAT_INTERVAL", "10s", &c.HeartbeatInterval},
		{"JOB_TIMEOUT", "5m", &c.JobTimeout},
		{"SHUTDOWN_TIMEOUT", "10s", &c.ShutdownTimeout},
	} {
		d, err := time.ParseDuration(get(field.key, field.fallback))
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("%s must be a positive Go duration", field.key)
		}
		*field.dest = d
	}
	if c.SnapshotInterval < time.Second || c.SnapshotInterval > time.Hour || c.SnapshotTimeout < 10*time.Millisecond || c.SnapshotTimeout > 30*time.Second {
		return Config{}, fmt.Errorf("snapshot interval requires 1s–1h and timeout 10ms–30s")
	}
	if c.RedisOperationTimeout < 10*time.Millisecond || c.RedisOperationTimeout > 5*time.Second {
		return Config{}, fmt.Errorf("REDIS_OPERATION_TIMEOUT must be between 10ms and 5s")
	}
	if c.PollInterval < time.Millisecond || c.PollInterval > time.Hour {
		return Config{}, fmt.Errorf("POLL_INTERVAL must be between 1ms and 1h")
	}
	if c.SchedulerPollInterval < 10*time.Millisecond || c.SchedulerPollInterval > time.Hour {
		return Config{}, fmt.Errorf("SCHEDULER_POLL_INTERVAL must be between 10ms and 1h")
	}
	if c.SchedulerOperationTimeout < 10*time.Millisecond || c.SchedulerOperationTimeout > 5*time.Minute {
		return Config{}, fmt.Errorf("SCHEDULER_OPERATION_TIMEOUT must be between 10ms and 5m")
	}
	if c.JobTimeout%time.Millisecond != 0 || c.JobTimeout > 24*time.Hour {
		return Config{}, fmt.Errorf("JOB_TIMEOUT must be a whole number of milliseconds from 1ms through 24h")
	}
	if !job.ValidLeaseDuration(c.LeaseDuration) {
		return Config{}, fmt.Errorf("LEASE_DURATION must be a whole number of milliseconds from 1ms through 24h")
	}
	if d := c.HeartbeatOperationTimeout; d < time.Millisecond || d > 10*time.Second || d%time.Millisecond != 0 {
		return Config{}, fmt.Errorf("HEARTBEAT_OPERATION_TIMEOUT requires whole milliseconds from 1ms to 10s")
	}
	if c.HeartbeatInterval < time.Millisecond || c.HeartbeatInterval%time.Millisecond != 0 || c.HeartbeatInterval >= c.LeaseDuration-CompletionReserve(c.LeaseDuration)-c.HeartbeatOperationTimeout {
		return Config{}, fmt.Errorf("HEARTBEAT_INTERVAL must use whole milliseconds and leave room in LEASE_DURATION for HEARTBEAT_OPERATION_TIMEOUT and completion")
	}
	return c, nil
}

func CompletionReserve(lease time.Duration) time.Duration {
	return max(100*time.Millisecond, min(2*time.Second, lease/5))
}

func validPort(s string) bool {
	p, err := strconv.ParseUint(s, 10, 16)
	return err == nil && p > 0
}

func validURL(raw, scheme, alt string) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != scheme && u.Scheme != alt) || u.Hostname() == "" || strings.ContainsAny(raw, " #") || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if u.Port() != "" && !validPort(u.Port()) {
		return false
	}
	if _, err = url.ParseQuery(u.RawQuery); err != nil {
		return false
	}
	if scheme == "redis" && u.Path != "" && u.Path != "/" {
		_, err = strconv.ParseUint(strings.TrimPrefix(u.Path, "/"), 10, 31)
		return err == nil
	}
	return true
}
