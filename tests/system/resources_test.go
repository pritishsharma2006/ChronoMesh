//go:build performance && reliability && linux

package system

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type usage struct {
	CPU, RSSMiB, HeapMiB, Go, Slots, Connections, Acquired, LockWaiters float64
}

func (u *usage) peak(v usage) {
	u.RSSMiB = max(u.RSSMiB, v.RSSMiB)
	u.HeapMiB = max(u.HeapMiB, v.HeapMiB)
	u.Go = max(u.Go, v.Go)
	u.Slots = max(u.Slots, v.Slots)
	u.Connections = max(u.Connections, v.Connections)
	u.Acquired = max(u.Acquired, v.Acquired)
	u.LockWaiters = max(u.LockWaiters, v.LockWaiters)
}
func number(v string) float64 { x, _ := strconv.ParseFloat(v, 64); return x }
func (b *bench) endpoint(i int) string {
	if b.Mode == "scrape" {
		return ops(i + 100)
	}
	return ops(i)
}
func (b *bench) snapshot(full bool) (map[string]usage, map[string]float64) {
	data := map[string]usage{}
	counters := map[string]float64{}
	roles := map[int]string{os.Getpid(): "driver"}
	for i, p := range b.procs {
		roles[p.cmd.Process.Pid] = map[int]string{1: "api", 2: "scheduler", 3: "workers"}[i/10]
	}
	dirs, _ := os.ReadDir("/proc")
	for _, d := range dirs {
		pid, e := strconv.Atoi(d.Name())
		if e != nil {
			continue
		}
		raw, e := os.ReadFile("/proc/" + d.Name() + "/stat")
		if e != nil {
			continue
		}
		fields := strings.Fields(string(raw))
		if len(fields) < 24 {
			continue
		}
		role := roles[pid]
		switch fields[1] {
		case "(postgres)":
			role = "postgres"
		case "(redis-server)":
			role = "redis"
		}
		if role == "" {
			continue
		}
		u := data[role]
		u.CPU += number(fields[13]) + number(fields[14])
		u.RSSMiB += number(fields[23]) * float64(os.Getpagesize()) / (1 << 20)
		data[role] = u
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	u := data["driver"]
	u.Go = float64(runtime.NumGoroutine())
	u.HeapMiB = float64(m.HeapAlloc) / (1 << 20)
	data["driver"] = u
	var connections, locks float64
	if b.p.QueryRow(b.ctx, "select count(*), count(*) filter(where wait_event_type='Lock') from pg_stat_activity where datname=current_database()").Scan(&connections, &locks) == nil {
		u := data["postgres"]
		u.Connections = connections
		u.LockWaiters = locks
		data["postgres"] = u
	}
	if b.Mode == "off" || !full {
		return data, counters
	}
	for i, p := range b.procs {
		start := time.Now()
		code, body := get(b.endpoint(i) + "/metrics")
		if code != 200 {
			b.t.Error("scrape failed", i)
			continue
		}
		counters["scrapeMS"] += float64(time.Since(start)) / 1e6
		counters["scrapeBytes"] += float64(len(body))
		role := roles[p.cmd.Process.Pid]
		u := data[role]
		u.Go += metric(body, "go_goroutines")
		u.HeapMiB += metric(body, "go_memstats_heap_alloc_bytes") / (1 << 20)
		u.Connections += metric(body, "chronomesh_db_pool_connections")
		u.Acquired += metric(body, "chronomesh_db_pool_acquired")
		u.Slots += metric(body, "chronomesh_worker_active_jobs")
		data[role] = u
		for _, key := range []string{"db_snapshot_refresh_duration_seconds_sum", "db_snapshot_refresh_duration_seconds_count"} {
			counters[key] += metric(body, "chronomesh_"+key)
		}
		if role != "workers" {
			continue
		}
		for _, key := range []string{"db_pool_waits_total", "db_pool_wait_seconds_total", "db_operation_duration_seconds_sum", "db_operation_duration_seconds_count", `worker_wakeups_total{trigger="empty"}`, `worker_wakeups_total{trigger="poll"}`, `worker_wakeups_total{trigger="notification"}`, `redis_notifications_received_total{outcome="valid"}`, `redis_notifications_received_total{outcome="merged"}`} {
			counters[key] += metric(body, "chronomesh_"+key)
		}
	}
	return data, counters
}

// Sample peaks separately from CPU, which uses differences over the whole phase.
func (b *bench) phase(name string) func() {
	first, c := b.snapshot(true)
	start := time.Now()
	peaks := map[string]usage{}
	merge := func(data map[string]usage) {
		for role, u := range data {
			x := peaks[role]
			x.peak(u)
			peaks[role] = x
		}
	}
	merge(first)
	done := make(chan struct{})
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		timer := time.NewTicker(200 * time.Millisecond)
		defer timer.Stop()
		for {
			select {
			case <-done:
				return
			case <-timer.C:
				// The process map changes during replacement. Only sample its endpoints.
				if b.Name == "recovery" {
					continue
				}
				next, _ := b.snapshot(b.Name != "observe")
				merge(next)
			}
		}
	}()
	return func() {
		close(done)
		<-joined
		last, values := b.snapshot(true)
		merge(last)
		elapsed := time.Since(start).Seconds()
		for role, u := range peaks {
			// Linux USER_HZ is 100 here, so ticks/s equals percent of one core.
			u.CPU = (last[role].CPU - first[role].CPU) / elapsed
			if name == "active" && b.Name == "recovery" && (role == "workers" || role == "postgres") {
				// Processes exited during the observation. Deltas are unavailable.
				u.CPU = -1
			}
			peaks[role] = u
		}
		b.Resources[name] = peaks
		if name == "active" {
			for key, n := range values {
				if name == "active" && b.Name == "recovery" && !strings.HasPrefix(key, "scrape") {
					continue
				}
				if !strings.HasPrefix(key, "scrape") {
					n -= c[key]
				}
				b.Values[key] = n
			}
			b.Values["sampleSeconds"] = elapsed
			if b.Mode == "scrape" {
				code, body := get("http://prometheus:9090/api/v1/query?query=sum(up)")
				if code != 200 || !strings.Contains(body, `,"3"]`) {
					b.t.Fatal("Prometheus targets unavailable", code)
				}
			}
		}
	}
}
