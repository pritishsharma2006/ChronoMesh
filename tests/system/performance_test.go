//go:build performance && reliability && linux

package system

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

type benchConfig struct {
	Scenario, Docker                                         string
	Jobs, Trials, Workers, Concurrency, Delay, Poll, Seconds int
	Profile                                                  bool
}
type variant struct {
	Name                        string
	N, W, C, Delay, Poll, Batch int
	Redis                       bool
	Mode                        string
}
type report struct {
	variant
	Trial                                                                                                      int
	Valid                                                                                                      bool
	Submitted, Accepted, Completed, Successful, Failed, Attempts, Deliveries, Violations, Unexpected, PeakHTTP int
	Seconds, Rate, APIrate, StartupMS                                                                          float64
	Utilization                                                                                                *float64
	Latency                                                                                                    map[string][]float64
	Values                                                                                                     map[string]float64
	Resources                                                                                                  map[string]map[string]usage
	Demo                                                                                                       []string `json:",omitempty"`
}
type samples map[string][]float64

func (s samples) add(key string, d time.Duration) { s[key] = append(s[key], float64(d)/1e6) }
func distribution(a []float64) []float64 {
	sort.Float64s(a)
	n := len(a)
	if n == 0 {
		return nil
	}
	var total float64
	for _, x := range a {
		total += x
	}
	p := func(k int) float64 { return a[(k*n+99)/100-1] }
	return []float64{float64(n), a[0], total / float64(n), p(50), p(90), p(95), p(99), a[n-1]}
}
func variants(c benchConfig) []variant {
	var out []variant
	base := variant{"", c.Jobs, c.Workers, c.Concurrency, c.Delay, c.Poll, 100, true, "normal"}
	add := func(name string, v variant) {
		throughput := []string{"api", "backlog", "combined", "sustained"}
		tuning := []string{"scale", "fixed", "concurrency", "delay"}
		if c.Scenario == "all" || c.Scenario == name ||
			c.Scenario == "throughput" && slices.Contains(throughput, name) ||
			c.Scenario == "tuning" && slices.Contains(tuning, name) {
			v.Name = name
			out = append(out, v)
		}
	}
	for _, name := range []string{"api", "backlog", "combined", "sustained", "latency"} {
		add(name, base)
	}
	for _, n := range []int{1, 2, 4, 8} {
		v := base
		v.W = n
		add("scale", v)
		v.C = 8 / n
		add("fixed", v)
	}
	for _, n := range []int{1, 4, 8, 16, 32} {
		v := base
		v.C = n
		add("concurrency", v)
	}
	for _, n := range []int{0, 10, 50, 100, -1} {
		v := base
		v.Delay = n
		add("delay", v)
	}
	for _, poll := range []int{100, 1000, 3000} {
		for _, shape := range []string{"sparse", "burst"} {
			v := base
			v.Poll = poll
			v.Mode = shape
			v.N = min(80, v.N)
			if shape == "sparse" {
				v.N = 4
			}
			v.Redis = false
			add("redis", v)
			v.Redis = true
			add("redis", v)
		}
	}
	for _, batch := range []int{2, 8, 32} {
		v := base
		v.N = 32
		v.Batch = batch
		v.W = 2
		v.C = 32
		v.Poll = 100
		add("recovery", v)
	}
	for _, poll := range []int{50, 250} {
		for _, b := range []int{4, 32} {
			v := base
			v.N = 32
			v.Batch = b
			v.Poll = poll
			add("schedule", v)
		}
	}
	for _, mode := range []string{"off", "slow", "refresh", "scrape"} {
		v := base
		v.W = 1
		v.Mode = mode
		add("observe", v)
	}
	v := base
	v.N = 3
	add("demo", v)
	return out
}

func writeJSON(t *testing.T, name string, v any) {
	b, e := json.Marshal(v)
	must(t, e)
	must(t, os.WriteFile("/results/"+name, b, 0600))
}
func TestPerformance(t *testing.T) {
	var c benchConfig
	must(t, json.Unmarshal([]byte(os.Getenv("PERF_CONFIG")), &c))
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Fatal("benchmark requires isolated PostgreSQL")
	}
	if c.Trials < 1 || c.Jobs < 1 {
		t.Fatal("invalid workload")
	}
	if c.Profile {
		f, e := os.Create("/results/cpu.pprof")
		must(t, e)
		defer f.Close()
		must(t, pprof.StartCPUProfile(f))
		defer pprof.StopCPUProfile()
		runtime.SetMutexProfileFraction(10)
		runtime.SetBlockProfileRate(100000)
		defer func() {
			for _, name := range []string{"heap", "allocs", "mutex", "block"} {
				f, e := os.Create("/results/" + name + ".pprof")
				must(t, e)
				must(t, pprof.Lookup(name).WriteTo(f, 0))
				must(t, f.Close())
			}
		}()
	}
	t.Run("environment", func(t *testing.T) {
		s := newTrial(t)
		info, e := s.cache.Info(s.ctx, "server").Result()
		must(t, e)
		field := func(data, key string) string {
			for line := range strings.SplitSeq(data, "\n") {
				if strings.HasPrefix(line, key) {
					_, v, _ := strings.Cut(line, ":")
					return strings.TrimSpace(v)
				}
			}
			return ""
		}
		read := func(path string) string { b, _ := os.ReadFile(path); return strings.TrimSpace(string(b)) }
		writeJSON(t, "environment.json", map[string]any{"config": c, "go": runtime.Version(), "cores": runtime.NumCPU(), "cpu": field(read("/proc/cpuinfo"), "model name"), "available": field(read("/proc/meminfo"), "MemAvailable"), "kernel": read("/proc/sys/kernel/osrelease"), "cpuMax": read("/sys/fs/cgroup/cpu.max"), "memoryMax": read("/sys/fs/cgroup/memory.max"), "postgres": s.scalar("show server_version"), "connections": s.scalar("show max_connections"), "redis": field(info, "redis_version")})
	})
	f, e := os.Create("/results/trials.jsonl")
	must(t, e)
	defer f.Close()
	rates := map[variant][]float64{}
	list := variants(c)
	for i := 1; i <= c.Trials; i++ {
		for j := range list {
			v := list[j]
			if i%2 == 0 {
				v = list[len(list)-1-j]
			}
			r := &report{variant: v, Trial: i, Values: map[string]float64{}, Resources: map[string]map[string]usage{}, Latency: map[string][]float64{}}
			fmt.Println("RUN", v, i)
			ok := t.Run(v.Name, func(t *testing.T) { runWorkload(newTrial(t), r, c.Seconds) })
			r.Valid = ok
			if !ok && r.Unexpected == 0 {
				r.Unexpected++
			}
			must(t, json.NewEncoder(f).Encode(r))
			if !ok {
				t.Fatal("invalid trial", v, i)
			}
			rate := r.Rate
			if v.Name == "api" {
				rate = r.APIrate
			}
			rates[v] = append(rates[v], rate)
			if v.Name == "demo" {
				fmt.Println(r.Demo)
			}
		}
	}
	var summary strings.Builder
	fmt.Fprintln(&summary, "Successful jobs/s (api uses accepted/s), min median max range")
	for _, v := range list {
		a := rates[v]
		sort.Float64s(a)
		n := len(a)
		fmt.Fprintf(&summary, "%+v %.2f %.2f %.2f %.2f\n", v, a[0], (a[(n-1)/2]+a[n/2])/2, a[n-1], a[n-1]-a[0])
	}
	if c.Scenario == "all" || c.Scenario == "plans" || c.Scenario == "repository" {
		databaseTrials(t, c, &summary)
	}
	if len(list) == 0 && c.Scenario != "plans" && c.Scenario != "repository" {
		t.Fatal("no workload")
	}
	must(t, os.WriteFile("/results/summary.txt", []byte(summary.String()), 0600))
}
