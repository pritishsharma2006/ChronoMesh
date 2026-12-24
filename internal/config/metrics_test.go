package config

import "testing"

func TestMetricsConfig(t *testing.T) {
	for k, v := range (env{"METRICS_ENABLED": "1", "API_METRICS_ADDR": ":9091", "WORKER_METRICS_ADDR": "host:9999", "SCHEDULER_METRICS_ADDR": "127.0.0.1:0", "METRICS_SNAPSHOT_TIMEOUT": "31s", "METRICS_SNAPSHOT_INTERVAL": "999ms"}) {
		if _, err := load(env{k: v}.lookup); err == nil {
			t.Error(k)
		}
	}
	cfg, err := load(env{"METRICS_ENABLED": "false"}.lookup)
	if err != nil || cfg.APIMetricsAddr+cfg.WorkerMetricsAddr+cfg.SchedulerMetricsAddr != "" {
		t.Fatal("disable")
	}
}
