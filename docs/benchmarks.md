# Distributed execution benchmarks

These measurements describe one local Linux VM, compiled Go processes and a controlled HTTP destination. They do not establish production capacity, multi-host scaling, real-time scheduling or exactly-once effects.

## Reproduce

The recorded measurements used Go 1.25.5. Report new runs separately with their actual compiler version.

Use PowerShell 7.4+, Go 1.26.12 and Docker Compose with Linux containers, from the repository root. Each invocation is opt-in and creates a unique internal network with no published ports. The image tags must be available to Docker. The runner cross-compiles the three services and a tagged test binary. It uses independent connection pools and the same schema isolation and invariant query as the [reliability suite](reliability.md). Only the disposable test database enables commit timestamps. No durability settings are relaxed.

```powershell
$run = './docs/benchmark.ps1'
& $run -Scenario demo -Trials 1
& $run -Scenario throughput -Jobs 1000 -Trials 5 -Seconds 10
& $run -Scenario tuning -Jobs 160
& $run -Scenario redis -Jobs 80
& $run -Scenario schedule -Jobs 32
& $run -Scenario recovery -Jobs 32
& $run -Scenario observe -Jobs 1000
& $run -Scenario latency -Jobs 1000
& $run -Scenario plans
& $run -Scenario repository
& $run -Scenario combined -Jobs 1000 -Workers 1 -Concurrency 8 -DelayMs 10 -PollMs 100 -OutputDirectory tmp/custom
```

Use `-Scenario all` for the entire matrix with one common base size. Individual scenarios also include `api`, `backlog`, `combined`, `sustained`, `scale`, `fixed`, `concurrency` and `delay`. Matrix dimensions override corresponding CLI defaults. Each test schema has a three-minute guard, with a two-hour suite deadline. Choose feasible size, delay and concurrency combinations. A timed out or failed run is invalid. Repeating a failed run does not validate its earlier measurements.

Each output directory defaults to a unique child of `tmp/benchmarks`. It contains environment JSON, one record per execution trial in `trials.jsonl`, a readable summary, and `database.jsonl` for repository or plan scenarios. On failure check the exit code and partial results. The script restores environment variables, tears down its Compose project and removes its temporary build directory. No service receives access to the Docker socket.

## Environment and method

- Intel Core i7-12650H, 16 logical CPUs available, Docker Engine 29.9.2, Compose 5.6.1, Linux 6.6.87.2-microsoft-standard-WSL2, Go 1.25.5 linux/amd64 with CGO off. Docker reported 8,151,818,240 bytes of RAM. Linux reported 6,855,256 KiB available at the start of the throughput suite. No additional runner cgroup CPU or memory cap. Other host activity was uncontrolled.
- PostgreSQL 17.11 with 100 connections allowed, Redis 7.4.12, Prometheus 3.5.0. Each application pool allows eight connections. Separate driver pool of four. One API, one scheduler and normally one worker with eight slots. Default benchmark polling is 100 ms for both scheduler and worker, scheduling and recovery batches 100, lease 3 s, heartbeat 600 ms with a 400 ms operation timeout. Metrics enabled, snapshot interval 15 s, timeout 400 ms. Only the scrape variant exposes the target ports configured in Prometheus, inside the test network.
- Fresh schema and processes per trial. Sequential startup to readiness (including migrations, 35 ms readiness polling and process launch) is timed separately. This is process startup on a running database with possibly cached pages. Warm-up submits 16 jobs and waits for drain when workers are present. Only the trial's own tables are truncated between warm-up and measurement. No cache flushes. Order reverses on even rounds. Five trials per variant except the demonstration and profiling. Fixed job sequence, no generator randomness, mixed delay index offset 17. Real UUIDs, OS scheduling and retry jitter remain stochastic.
- Up to 16 concurrent submitters post small jobs with an empty object payload. Only the loopback receiver's ephemeral address is allowed. It returns 204 after a requested 10 ms by default. Request bodies are drained. Measurements include loopback and shared-host contention. The primary 1,000-job size kept repeated experiments practical. Shorter 160-job sweeps limit the slow single-slot and 100 ms cases, at the expense of noisier samples. No 5,000 or 10,000 job end-to-end capacity claim.
- Rates and local elapsed times use monotonic Go clocks. Final counts use committed PostgreSQL state. A 5 ms completion poll plus query time adds drain detection lag. Per-job boundaries combine database timestamps and Go wall timestamps on the same Linux kernel, without a cross-machine offset correction. PostgreSQL commit timestamps record transaction commit time, which can precede the client's durability acknowledgement. Small clock adjustments and timestamp resolution matter. The latency run separately times worker-side acknowledgements.
- Percentiles use sorted nearest rank, one-based ceiling of probability times count. Tables show the median of each trial statistic, including per-trial minima and maxima for latency. Rate ranges span all trial rates. Per-job end-to-end samples are joined by job ID. No independent percentiles are added. All measured outliers are retained.

## Throughput

| Workload | Min/s | Median/s | Max/s | Range/s | Median elapsed s | Median startup ms |
|---|---:|---:|---:|---:|---:|---:|
| API only | 3943.31 | 5297.74 | 5503.44 | 1560.13 | 0.19 | 546.78 |
| Preloaded | 512.34 | 541.67 | 546.51 | 34.17 | 1.85 | 949.41 |
| Combined | 535.29 | 547.71 | 553.72 | 18.43 | 1.83 | 873.76 |
| Paced | 99.67 | 99.88 | 99.89 | 0.22 | 10.01 | 850.37 |

API-only measures creation responses from the start of the submission loop through the last 201, without workers. Each trial left 1,000 verified pending jobs and zero executions. Its slowest trial took 254 ms versus a median 189 ms. The short window magnifies stalls and the cause was not isolated.

Preloading inserts pending jobs in one uncommitted transaction. The timer includes release by COMMIT, worker polling and drain. There is no API submission cost or Redis publish in that window. Combined starts before generating the first request and includes submission through drain. Both confirmed 1,000 successes and 1,000 matching attempts and deliveries each time.

Paced submits 1,000 jobs at 10 ms spacings. The observation ends at the first count query after the ten-second target and submission loop. The measured counts were 999, 999, 997, 999 and 999. All 1,000 eventually succeeded in each trial. The rate uses the observed count and actual window duration. Total elapsed also includes final drain. This short, input-limited test does not locate sustained saturation.

## Latency

Milliseconds, 1,000 samples per trial per row. Claim is the stored attempt start after selection. Eligibility is the stored due time. Receiver entry and the instant before response writing bound receiver service. Response to commit includes network return and persistence. Burst queueing dominates time to claim.

| Workload and interval | Min | Mean | P50 | P90 | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|
| Burst API | 1.99 | 3.28 | 3.21 | 3.94 | 4.27 | 5.28 | 6.89 |
| Submit to claim | 5.73 | 818.80 | 813.63 | 1441.73 | 1521.78 | 1583.12 | 1602.31 |
| Eligible to claim | 4.09 | 817.55 | 812.46 | 1440.12 | 1520.20 | 1581.85 | 1600.90 |
| Claim to receiver | 0.93 | 1.41 | 1.27 | 1.95 | 2.30 | 3.16 | 5.84 |
| Receiver service | 10.01 | 10.45 | 10.40 | 10.93 | 11.01 | 11.09 | 11.17 |
| Response to commit | 0.64 | 0.94 | 0.86 | 1.23 | 1.43 | 2.24 | 2.92 |
| Claim to commit | 11.77 | 12.81 | 12.68 | 13.53 | 13.94 | 15.74 | 17.73 |
| Submit to commit | 21.91 | 831.51 | 826.35 | 1454.18 | 1534.45 | 1595.92 | 1616.41 |
| Paced submit to commit | 13.40 | 17.68 | 14.72 | 17.13 | 20.83 | 91.02 | 114.10 |

A separate five-burst latency run enabled worker info logs and read the structured durations after process exit, excluding warm-up IDs. Each trial had 1,000 paired samples. Worker HTTP includes local ownership setup and executor time. Persistence is the call through acknowledgement, including pool wait. Median throughput with these probes was 548.73/s (536.71–563.11).

| Worker interval ms | Min | Mean | P50 | P90 | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|
| HTTP execution | 10.27 | 10.77 | 10.72 | 11.24 | 11.35 | 11.55 | 12.06 |
| Persistence acknowledgement | 1.07 | 1.54 | 1.38 | 2.19 | 2.50 | 3.29 | 4.46 |

## Worker scaling and receiver sensitivity

Each row is five 160-job combined bursts. Rates are durable successes per second. Tail columns are submission-to-commit milliseconds. CPU is aggregate worker percent of one core, memory is peak combined worker RSS in MiB, PG is peak sampled database sessions out of 100 including observers. Waits count worker pool acquisitions that waited. DB is mean worker repository call time in ms including pool acquisition. HTTP is peak overlapping handlers. Busy estimates slot occupancy from summed claim-to-commit durations divided by slots times elapsed. These include initial claim transaction time and exclude final acknowledgement. All columns other than extrema are medians across trials.

| Workers × slots | Min | Median | Max | P95 | P99 | CPU | MiB | PG | Waits | DB | HTTP | Busy % | Speedup | Efficiency % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 × 8 | 490.12 | 521.46 | 537.20 | 254.66 | 264.95 | 57.46 | 18.99 | 19 | 0 | 1.47 | 8 | 83.57 | 1.00 | 100 |
| 2 × 8 | 463.59 | 905.86 | 944.23 | 132.03 | 138.65 | 110.15 | 37.48 | 27 | 0 | 1.88 | 16 | 74.90 | 1.74 | 86.86 |
| 4 × 8 | 1067.63 | 1237.69 | 1289.01 | 95.38 | 98.39 | 202.79 | 71.88 | 44 | 14 | 3.04 | 28 | 58.43 | 2.37 | 59.34 |
| 8 × 8 | 1127.67 | 1356.44 | 1375.38 | 82.41 | 85.01 | 248.66 | 145.19 | 75 | 41 | 5.92 | 44 | 42.34 | 2.60 | 32.52 |
| Fixed 1 × 8 | 512.02 | 517.52 | 538.00 | 260.43 | 271.26 | 59.86 | 18.81 | 19 | 0 | 1.49 | 8 | 83.08 | 1.00 | 100 |
| Fixed 2 × 4 | 527.58 | 534.73 | 538.45 | 248.04 | 258.81 | 67.93 | 35.84 | 19 | 0 | 1.55 | 8 | 86.06 | 1.03 | 51.66 |
| Fixed 4 × 2 | 309.45 | 514.77 | 535.92 | 248.92 | 261.18 | 82.77 | 71.52 | 20 | 0 | 1.82 | 8 | 86.15 | 0.99 | 24.87 |
| Fixed 8 × 1 | 479.82 | 491.40 | 494.48 | 270.54 | 282.69 | 96.14 | 142.66 | 19 | 0 | 1.81 | 8 | 81.42 | 0.95 | 11.87 |

Speedup divides median throughput by that series' one-worker median. Efficiency divides speedup by worker count. The fixed-capacity series peaks at two workers. At eight slots per worker the median still rises at eight workers, but doubling from four gains only 9.6%. Pressure on the database and lower occupancy coincide with diminishing returns. Short bursts also spend proportionally more time filling and draining many slots. The slow 2 × 8 trial (round 3) had 6.06 ms per worker DB call and the slow fixed 4 × 2 trial (round 4) had 6.04 ms. Both are well above typical call latencies. The measurements cannot isolate host stalls from server contention.

| Slots | Min | Median | Max | P95 | P99 | CPU | MiB | PG | Waits | DB | HTTP | Busy % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 48.87 | 66.54 | 68.17 | 2232.13 | 2335.92 | 13.06 | 19.62 | 13 | 0 | 1.82 | 1 | 90.63 |
| 4 | 270.33 | 279.65 | 281.16 | 507.80 | 531.28 | 32.86 | 18.87 | 15 | 0 | 1.40 | 4 | 88.67 |
| 8 | 508.16 | 513.97 | 532.70 | 256.79 | 268.35 | 57.26 | 19.04 | 20 | 0 | 1.57 | 8 | 83.19 |
| 16 | 795.67 | 814.26 | 825.40 | 150.37 | 157.63 | 82.31 | 18.98 | 19 | 9 | 1.80 | 16 | 67.57 |
| 32 | 729.51 | 1039.63 | 1142.11 | 107.65 | 116.29 | 103.38 | 19.14 | 20 | 29 | 2.53 | 32 | 46.68 |

For a trusted local receiver that can handle the load, one worker with 16 slots is a reasonable starting point. It trades nine median pool waits for lower P95 and a tighter range than 32 slots. Median sampled PostgreSQL lock waiters were zero across these sweeps. Sampling misses short waits. The receiver had no explicit concurrency cap, handled 32 simultaneous requests in that series and shares the driver's resources. No independent receiver saturation test was performed. Production defaults remain unchanged.

| Requested delay ms | Min | Median | Max | P95 | P99 | Busy % | Delay-only ceiling/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 0 | 889.45 | 1048.46 | 1147.05 | 110.90 | 114.79 | 35.31 | unbounded |
| 10 | 474.24 | 510.35 | 526.24 | 261.58 | 271.31 | 81.55 | 800 |
| 50 | 137.20 | 137.98 | 141.18 | 1061.78 | 1117.43 | 92.84 | 160 |
| 100 | 73.13 | 73.75 | 75.19 | 2019.44 | 2127.35 | 96.07 | 80 |
| Mixed | 167.78 | 170.15 | 171.14 | 810.29 | 884.56 | 91.02 | 200 |

The theoretical ceiling divides eight slots by mean requested sleep in seconds, ignoring all other costs. Mixed cycles through the four delays equally. At 100 ms the downstream delay dominates occupied time.

## Resource sampling

Median phase CPU% and sampled peak RSS MiB for the combined 1,000-job run. Final columns are median active peak Go heap MiB and goroutines. The worker's median sampled active peak was seven slots.

| Role | Idle CPU / RSS | Warm CPU / RSS | Active CPU / RSS | Quiet CPU / RSS | Heap | Goroutines |
|---|---:|---:|---:|---:|---:|---:|
| API | 0 / 14.75 | 60.67 / 18.32 | 27.59 / 22.74 | 4.58 / 23.39 | 5.59 | 42 |
| Scheduler | 7.54 / 14.62 | 0 / 16.12 | 2.14 / 18.33 | 4.63 / 18.93 | 3.82 | 14 |
| Worker | 7.62 / 14.88 | 76.09 / 17.17 | 65.12 / 20.02 | 4.58 / 20.92 | 4.08 | 41 |
| PostgreSQL | 0 / 149.48 | 26.01 / 410.94 | 81.86 / 458.15 | 0 / 460.43 | — | — |
| Redis | 0 / 8.50 | 0 / 8.50 | 2.76 / 8.50 | 0 / 8.50 | — | — |
| Driver and receiver | 7.54 / 20.48 | 25.36 / 20.83 | 36.28 / 21.66 | 4.68 / 21.15 | 3.13 | 79 |

The runner reads Linux /proc in a private shared PID namespace, using user plus system tick deltas (100 ticks/s, 100% per core) and resident pages. PostgreSQL summed RSS counts shared pages repeatedly. These are process measures, not container working sets. Process churn can invalidate CPU differences, especially across a killed worker and its replacement. Exclude recovery resource deltas from interpretation. Go heap and goroutines come from application collectors and driver runtime stats. PostgreSQL sessions and lock waiters come from pg_stat_activity. Phases have endpoint samples plus 200 ms polling, except recovery uses endpoints only and observability omits intermediate collector reads. Idle is 120 ms, quiet 200 ms. Short phases suffer from tick quantization, observer work and missed peaks. No leak inference is possible.

## External service example

Run `pwsh -NoProfile -File docs/benchmark.ps1 -Scenario demo -Trials 1`. The small [Go client and receiver](../tests/system/execution_test.go) live outside the application processes. They use the public REST API, with database access reserved for the verification harness. The client submits three jobs via `POST /api/v1/jobs`. The first targets `/0` immediately, the second targets `/delay` with an RFC 3339 timestamp 500 ms ahead, and the third targets `/retry`. The receiver returns 503 on attempt one of that job and 204 on attempt two. The client then checks `GET /api/v1/jobs/{id}` and prints paths, job IDs, statuses and attempt counts.

The observed run ended with three successes and four deliveries. The receiver matched `X-ChronoMesh-Job-ID` and `X-ChronoMesh-Attempt` to the stored attempt history. A downstream service can use the stable job ID as a unique key in the same transaction as its business effect. The changing attempt number is useful for diagnostics. The demonstration checks identity and deliberately exercises redelivery without performing a real business effect.

## Redis notification comparison

One eight-slot worker, 10 ms receiver. Sparse means four submissions 300 ms apart. Burst means 80 submissions with 16 clients. Each pair reverses order on alternate rounds. Identical benchmark-only worker overlays count empty successful claims and full-channel signal drops using two extra label values. The poll trigger includes immediate capacity refills. Scans/s is all dispatcher scans (notification plus poll) per observed active second, including empty operations. Merged signals are actual full-channel drops, which can also include a subscription catch-up. Counters are deltas between boundary scrapes. Tiny sparse samples make P95 the maximum of four.

| Shape | Poll ms | Redis | Submit to claim P50 ms | P95 ms | Eligible to claim P95 ms | Empty | Scans/s | Valid messages | Merged | Busy % |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Sparse | 100 | off | 77.40 | 94.47 | 93.22 | 6 | 9.82 | 0 | 0 | 0.82 |
| Sparse | 100 | on | 3.67 | 17.57 | 17.02 | 9 | 13.93 | 4 | 0 | 0.78 |
| Burst | 100 | off | 149.99 | 205.12 | 203.57 | 1 | 274.40 | 0 | 0 | 55.18 |
| Burst | 100 | on | 70.58 | 126.84 | 125.04 | 1 | 362.56 | 80 | 78 | 77.64 |
| Sparse | 1000 | off | 368.90 | 969.83 | 969.51 | 0 | 1.00 | 0 | 0 | 0.86 |
| Sparse | 1000 | on | 6.84 | 50.31 | 49.64 | 0 | 4.30 | 4 | 0 | 0.75 |
| Burst | 1000 | off | 1048.99 | 1105.99 | 1104.44 | 1 | 56.98 | 0 | 0 | 12.50 |
| Burst | 1000 | on | 72.08 | 127.03 | 126.27 | 1 | 360.07 | 80 | 78 | 77.69 |
| Sparse | 3000 | off | 2371.56 | 2972.31 | 2971.84 | 0 | 0.33 | 0 | 0 | 0.33 |
| Sparse | 3000 | on | 4.32 | 12.75 | 9.84 | 0 | 4.30 | 4 | 0 | 0.78 |
| Burst | 3000 | off | 3043.71 | 3103.15 | 3101.48 | 1 | 20.93 | 0 | 0 | 4.30 |
| Burst | 3000 | on | 69.74 | 124.87 | 123.88 | 1 | 360.21 | 80 | 77 | 78.30 |

At one second, sparse submission-to-claim P95 dropped by 919.52 ms and scans rose by 3.30/s. Starting soon after warm-up often leaves a near-full polling interval to wait. The experiment measures that phase explicitly, with no random arrival model. Shorter bursts also concentrate scans in a smaller denominator. These measurements support wake-up latency improvements under these conditions. They do not establish greater saturated throughput. PostgreSQL remains authoritative.

## Scheduling and catch-up

Each trial submits 11 immediate jobs, 11 jobs sharing one eligibility timestamp and ten jobs receiving 503 once. Eight independent enabled recurring schedules have the same seeded first cursor, approximately 500 ms ahead. Subsequent occurrences use an annual expression. This isolates selection and one materialization per schedule, without waiting for a calendar boundary. Worker polling remains 100 ms. These timing experiments add a test-schema trigger recording the transition into pending and the previous eligibility time. The transition row's commit timestamp lets the observer see a promotion even after a fast subsequent claim.

Each cell shows P50 / P95 milliseconds **after eligibility**, excluding intentional waiting. Occurrence timing uses the persisted job creation timestamp (transaction start). Promotion refers to commit. Retry delay and jitter are chosen by the production policy.

| Scheduler ms | Batch | Delayed promotion | Delayed claim | Occurrence | Retry promotion | Retry claim |
|---:|---:|---:|---:|---:|---:|---:|
| 50 | 4 | 78.06 / 139.05 | 89.41 / 143.01 | 26.56 / 87.28 | 43.94 / 79.20 | 49.52 / 84.69 |
| 50 | 32 | 22.91 / 22.91 | 53.65 / 85.31 | 37.55 / 42.75 | 28.50 / 57.11 | 33.17 / 62.37 |
| 250 | 4 | 461.56 / 740.69 | 489.64 / 747.52 | 209.10 / 488.11 | 249.68 / 684.93 | 295.09 / 696.26 |
| 250 | 32 | 133.53 / 133.53 | 185.11 / 197.51 | 146.49 / 151.59 | 153.28 / 248.59 | 174.39 / 268.66 |

A batch of four requires at least three passes for 11 delayed jobs. The 250 ms poll illustrates the resulting tail. Each of 20 trials ended with 40 successes and 50 deliveries. The observer found no early claims, changed retry due times during promotion, duplicates, missing occurrences or extra attempts.

## Crash recovery

The first worker fills 32 slots with requests that receive no reply. Once all are at the receiver, the driver sends SIGKILL and records observed exit. A replacement worker takes a separate 3.6 s job that requires renewal. Its remaining slots handle replacements. The scheduler polls every 100 ms. All 15 trials recorded 32 abandoned attempts, 32 successful replacements, and a healthy job that succeeded on its only attempt. That makes 33 logical successes and 65 deliveries per trial. The expected repeats illustrate why downstream deduplication matters.

The first four timing columns show median P50 / P95 in ms over 32 abandoned jobs per trial. Recovery throughput counts abandoned attempts from first eligibility through last committed recovery. This deliberately includes polling phase and excludes lease wait, replacement HTTP and healthy work.

| Batch | Exit to expiry | Expiry to recovery | Recovery to claim | Claim to commit | Recovered/s min / median / max |
|---:|---:|---:|---:|---:|---:|
| 2 | 2960.57 / 2960.57 | 792.30 / 1638.48 | 3.50 / 6.50 | 14.36 / 16.67 | 18.66 / 19.53 / 20.05 |
| 8 | 2955.10 / 2955.10 | 206.92 / 415.85 | 4.22 / 36.71 | 19.21 / 28.77 | 66.46 / 76.95 / 83.70 |
| 32 | 2955.75 / 2957.28 | 95.43 / 95.43 | 21.27 / 21.27 | 32.89 / 38.81 | 276.35 / 335.31 / 834.27 |

At batch 32 the backlog can drain in one pass. Its high rate variability reflects the short interval from eligibility to the next scheduler pass. Lease expiry itself still took nearly three seconds.

## Evidence files

The compact CSV exports round floating values to six decimals. Use the run number to join the first three tables. Names in the first column of the database tables identify the operation. A fresh execution writes the underlying unrounded JSON records. The driver does not publish application logs, credentials or machine-specific paths.

- [Execution trials](measurements/trials.csv) contains every completed comparison and the separate demo. W and C are processes and slots per worker, N is the requested cohort size, Poll and Delay are milliseconds. Delay −1 is mixed. Poll is the scheduler interval only in the schedule scenario. Backlog counts inserted rows as submitted and accepted. Scheduling adds eight occurrences. Recovery adds one healthy control and uses two successive processes. Rate counts successful logical jobs/s, APIrate counts accepted jobs/s only in API-only mode. The valid message counter is distinct from the Valid trial flag. Empty and merged counters are available only in the Redis comparison. Treat missing fields and counters for disabled collectors as unavailable.
- [Latency distributions](measurements/latency.csv) gives count and all seven requested statistics in ms per trial. Submit intervals include intentional waits in the scheduling and demo workloads. Recovery intervals include the initial lease wait where indicated. Eligibility for the first retryable attempt is omitted because its original timestamp was overwritten. Replacement eligibility is measured separately. Backlog eligibility includes pre-commit staging time.
- [Process samples](measurements/resources.csv) gives the four phases per role. Go denotes goroutines. Active CPU −1 indicates discontinuous counters after worker death. Slot utilization is estimated only for single-attempt fixed-capacity execution trials. It is null in JSON and blank in CSV for API-only, demo, scheduling and recovery runs because the duration sum covers only final attempts.
- [Repository waves](measurements/repository.csv) stores each pool latency in the MS field, separated by semicolons. [Plan measurements](measurements/plans.csv) stores all plan nodes in preorder. Each array holds node type, relation, index, actual rows per loop, loops, rows removed by filter and join filter, shared hits, reads, dirtied blocks, sort method and actual total ms. Null indicates an absent EXPLAIN field. Parent buffers include descendants. Do not sum them across nodes.
- [Variability](measurements/summary.csv) includes min, median, max and span, using individual calls for repository latency and per-trial statistics for process tests.
- [Incomplete runs](measurements/incomplete.csv) preserves partial timing records outside the comparisons. An early runner build failed on a type name collision and missing import before any work. An instrumentation-off readiness check relying on a database application name timed out before submission. The repeated observability matrix checks service startup messages in all modes. The original large-fixture invariant search was cancelled after a nested-loop plan at 50,000 jobs. Counting all violations with identical predicates avoids the early-exit plan. A setup assertion also expected a full batch on a single-job ownership claim. It now checks the requested size separately.

## Observability cost

Five alternating 1,000-job combined trials per mode, all using info logs for startup detection. Off disables application recording and listeners together. Slow enables both with an initial API snapshot and a one-hour refresh period. Refresh uses one second. Scrape adds Prometheus every 250 ms against all three roles, with three up targets required. The existing configuration couples listeners and instrumentation, so their individual costs are unresolved. Enabled modes also have diagnostic boundary reads. Scrape columns describe the driver's final sequential reads of all three endpoints, including transfer, without measuring Prometheus ingestion time. Snapshot cost is total measured refresh time in the active phase.

| Mode | Min / median / max successes/s | P95 ms | App CPU % | RSS MiB | Read ms | Bytes | Refreshes / ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Off | 530.43 / 544.54 / 552.60 | 1544.12 | 91.14 | 48.70 | — | — | — |
| Slow | 256.87 / 545.20 / 558.51 | 1543.22 | 92.01 | 55.96 | 7.00 | 81113 | 0 / 0 |
| Refresh | 247.29 / 541.82 / 550.17 | 1554.18 | 91.11 | 56.13 | 5.73 | 81139 | 2 / 1.91 |
| Scrape | 499.55 / 536.08 / 556.33 | 1527.57 | 99.42 | 62.34 | 5.36 | 81120 | 2 / 1.97 |

CPU and RSS sum the per-role medians. Round three had two consecutive slow runs in slow and refresh modes. Mean claim-to-receiver latencies rose to 6.01 and 6.23 ms while receiver service remained near 10.49 ms. The cause is uncertain. Overlapping ranges preclude a precise overhead attribution.

## Worker profiling

Run `pwsh -NoProfile -File docs/benchmark.ps1 -Scenario combined -Profile -Trials 1 -Jobs 1000`, then `go tool pprof -top <output-directory>/worker-cpu.pprof`. Substitute allocs, heap, mutex or block for cpu. A build overlay adds file-only profiling to one worker. The driver also writes separate profiles. Neither opens a profiling endpoint.

The separate profiling run passed at 545.12 successes/s, excluded from rate comparisons. Over 2.70 seconds, worker CPU samples totaled 1.04 seconds. Syscall6 accounted for 41.35% flat and futex 11.54%. Sampled allocations totaled 52.94 MB including 6.17 MB in flate writer construction and 4.02 MB in buffered writer construction. The profiler itself accounted for 1,184 KiB of the 8,265 KiB sampled live heap. Runtime unlock accounted for 93.28% of 17.11 ms sampled mutex delay. Select accounted for 93.79% of 44.23 aggregate goroutine-blocked seconds, including background waits. This short sample includes startup, scrapes and profiling overhead. It does not identify a clear application mutex or CPU loop to rewrite.

## PostgreSQL plans and recovery investigation

The deterministic status mix is 75% succeeded and 5% each pending, scheduled, retry wait, running and dead letter. Three percent of all jobs initially have expired leases. Histories include prior failures, three attempts for dead letters and distinct tokens. Schedules number one tenth of jobs. Each size uses a fresh schema and ANALYZE. Each exact statement has a warm-up and five EXPLAIN (ANALYZE, BUFFERS) executions inside rolled-back transactions. Selection locks are acquired before measuring the recovery update. Sparse and idle variants move all but one and then all leases into the future and reanalyze. No contention is injected into these plans.

| Median execution ms | 10k | 50k | 100k |
|---|---:|---:|---:|
| Lock 32 expired pairs | 0.99 | 5.60 | 12.60 |
| Consistency probe on populated backlog | 0.76 | 5.38 | 16.75 |
| Recover 32 locked pairs | 1.54 | 1.07 | 1.59 |
| One expired pair | 0.03 | 0.05 | 0.11 |
| Empty lock scan | 0.02 | 0.03 | 0.06 |
| Empty consistency check | 0.02 | 0.05 | 0.05 |
| Global snapshot | 2.96 | 16.82 | 33.11 |

At 100k, the median-time expired selection plan read 3,000 candidates through jobs_expiring, probed the unique job and attempt-number index for ownership and history, sorted and locked 32 pairs. It had 25,087 shared hits and zero reads. No full attempt scan was necessary here. Work grows with the expired set even when the lock limit stays fixed. Consistency is normally checked only when selection returns nothing. Bounding candidates before validating histories could starve valid rows behind malformed or locked pairs. The cheap idle path and lack of a verified safe alternative favor retaining the existing transactional checks. Snapshot aggregation legitimately scanned the full table, two loops averaging 50,000 rows. Frequency and retained history matter.

At 100k the median claim selection took 0.06 ms (jobs_pending, 32 rows). Delayed and retry promotions used jobs_due and primary-key lookups at 0.74 and 0.94 ms. Recurring selection used schedules_due at 0.11 ms. Dead-letter pagination used jobs_dead_letter at 0.12 ms for 51 rows. General listing used jobs_recent with an incremental sort at 0.16 ms. Full planning times, execution times, filter counts and buffers are in the plan export. No production SQL, indexes, pool settings, defaults or migrations changed. There is no production before-and-after comparison.

## Repository operation timings

Each cell is the median individual call in milliseconds across five waves after one warm-up wave. Columns identify starting history, independent pools and requested batch. Each pool runs one concurrent call per wave. Fixtures are separate by configuration, with small incremental mutations across waves. Batch applies to claims, promotions, recovery and recurring work. Ownership operations use separate single-job setup claims outside timing. Concurrent recurring calls may skip overlapping cursors. Intentional pending and running fixture rows remain for invariant checks after each operation group. Pages request 50 items. Replay reuses an existing key. Bytes and allocations are median process-wide Go runtime deltas per call at 100k, one pool, batch one. These include incidental driver work and exclude server memory.

| Operation | 10k 1×1 | 1×8 | 4×1 | 4×8 | 100k 1×1 | 1×8 | 4×1 | 4×8 | B/op | allocs/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Submit | 0.94 | 0.98 | 2.01 | 1.43 | 1.22 | 0.99 | 1.43 | 1.33 | 4264 | 51 |
| Get | 0.24 | 0.28 | 0.45 | 0.24 | 0.24 | 0.23 | 0.24 | 0.26 | 3896 | 46 |
| List | 0.37 | 0.31 | 0.54 | 0.33 | 0.37 | 0.35 | 0.35 | 0.38 | 43168 | 285 |
| Claim | 2.15 | 2.04 | 3.31 | 2.64 | 1.76 | 1.98 | 2.35 | 5.74 | 5360 | 70 |
| Renew | 1.47 | 1.54 | 2.68 | 1.78 | 1.37 | 1.50 | 2.03 | 2.22 | 2856 | 51 |
| Success | 1.80 | 1.63 | 2.60 | 2.35 | 1.96 | 1.41 | 2.26 | 2.12 | 3616 | 64 |
| Retryable failure | 1.46 | 1.35 | 2.04 | 1.79 | 1.45 | 1.32 | 2.04 | 2.16 | 3664 | 68 |
| Delayed promotion | 1.30 | 1.81 | 1.79 | 2.28 | 1.20 | 1.13 | 1.80 | 2.82 | 384 | 7 |
| Retry promotion | 1.23 | 1.45 | 1.56 | 1.78 | 1.45 | 1.43 | 1.91 | 2.35 | 848 | 12 |
| Recovery | 3.07 | 3.76 | 4.31 | 3.55 | 12.33 | 12.43 | 14.08 | 15.60 | 2672 | 44 |
| Recurring | 2.71 | 11.13 | 3.49 | 12.99 | 6.94 | 10.55 | 3.10 | 14.03 | 4408 | 87 |
| Dead letters | 0.33 | 0.38 | 0.40 | 0.34 | 0.39 | 0.31 | 0.36 | 0.40 | 44136 | 333 |
| Replay | 1.31 | 1.49 | 1.78 | 1.78 | 1.37 | 1.62 | 1.75 | 1.74 | 6552 | 90 |
| Snapshot | 2.18 | 2.40 | 2.79 | 2.38 | 14.22 | 14.12 | 18.25 | 20.27 | 1168 | 10 |

Snapshot and recovery showed the clearest retained-history sensitivity. Repository timings include client round trips and transaction work. EXPLAIN timings include executor instrumentation and exclude client overhead. The two series are separate experiments.
