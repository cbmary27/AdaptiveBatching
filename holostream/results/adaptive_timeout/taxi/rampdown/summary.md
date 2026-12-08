# Experiment `taxi-rampdown`

- **Pipeline:** `taxi` (NYC taxi trips: parse, clean, trip metrics, per-route stats (keyBy). Real work, records shrink 170 B -> 50 B.)
- **Baseline:** `static`; **policies:** `timeout`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** b3e46ee on timeout-final-experiments (+2 uncommitted changes)
- **Config overrides (all policies):** BatchSize=32768, MaxBatchSize=32768, EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms, MinPendingBatchTimeout=10ms, MaxPendingBatchTimeout=200ms, EnableAdaptiveTimeoutController=false
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | n/a |  | 0 |  |
| `timeout` | n/a |  | 0 |  |

## Step 2: ramp-down from the healthy rate

One run per policy and rep: warm-up 60 s at 99700 rec/s, then 9 steps of 30 s from 99700 down to 1000 rec/s (no restart between steps). Each step is measured after its first 10 s: percentiles over every record (2% histogram buckets), mean ± sample std over the reps, % vs `static` in brackets.

### p50 latency (ms)

| rate (rec/s) | `static` | `timeout` |
|---|---|---|
| 99700 | 48.8 ± 1.1 | 45.1 ± 0.5 (-7.6%) |
| 87400 | 49.5 ± 0.6 | 45.4 ± 0.0 (-8.2%) |
| 75000 | 53.5 ± 0.6 | 45.7 ± 0.5 (-14.7%) |
| 62700 | 56.8 ± 0.7 | 45.7 ± 0.5 (-19.6%) |
| 50400 | 64.0 ± 0.7 | 49.1 ± 0.0 (-23.2%) |
| 38000 | 74.5 ± 0.0 | 51.1 ± 0.0 (-31.4%) |
| 25700 | 98.3 ± 1.9 | 51.1 ± 0.0 (-48.0%) |
| 13300 | 167.7 ± 0.0 | 62.3 ± 0.0 (-62.8%) |
| 1000 | 755.5 ± 0.0 | 479.1 ± 9.5 (-36.6%) |

### p99 latency (ms)

| rate (rec/s) | `static` | `timeout` |
|---|---|---|
| 99700 | 113.0 ± 5.8 | 111.4 ± 3.4 (-1.4%) |
| 87400 | 101.0 ± 6.5 | 95.3 ± 21.2 (-5.7%) |
| 75000 | 98.2 ± 12.9 | 91.4 ± 2.8 (-6.9%) |
| 62700 | 101.0 ± 6.5 | 82.9 ± 6.6 (-17.9%) |
| 50400 | 102.9 ± 2.3 | 70.7 ± 4.2 (-31.3%) |
| 38000 | 115.9 ± 1.3 | 69.3 ± 1.6 (-40.2%) |
| 25700 | 154.9 ± 0.0 | 70.6 ± 0.8 (-54.4%) |
| 13300 | 275.2 ± 0.0 | 82.2 ± 0.0 (-70.1%) |
| 1000 | 977.3 ± 0.0 | 649.1 ± 7.4 (-33.6%) |

### mean latency (ms)

| rate (rec/s) | `static` | `timeout` |
|---|---|---|
| 99700 | 53.4 ± 2.4 | 48.2 ± 0.9 (-9.6%) |
| 87400 | 51.9 ± 0.8 | 46.8 ± 1.9 (-9.8%) |
| 75000 | 54.4 ± 2.2 | 47.7 ± 0.9 (-12.2%) |
| 62700 | 59.0 ± 0.9 | 47.6 ± 0.5 (-19.3%) |
| 50400 | 64.7 ± 0.5 | 48.2 ± 0.3 (-25.5%) |
| 38000 | 75.5 ± 0.2 | 50.1 ± 0.3 (-33.6%) |
| 25700 | 98.6 ± 0.3 | 51.8 ± 0.2 (-47.4%) |
| 13300 | 168.1 ± 0.3 | 61.5 ± 0.1 (-63.4%) |
| 1000 | 746.8 ± 2.7 | 474.6 ± 5.5 (-36.5%) |

### Throughput

Sink rate in rec/s (expected = rate x selectivity 0.967), and in how many reps the step kept up (sink ≥ 95% of expected, p50 not growing, median p50 ≤ 2000 ms).

| rate (rec/s) | expected | `static` | `timeout` |
|---|---|---|---|
| 99700 | 96413 | 96781 (kept up 3/3) | 96650 (kept up 3/3) |
| 87400 | 84515 | 85052 (kept up 3/3) | 84888 (kept up 3/3) |
| 75000 | 72524 | 72937 (kept up 3/3) | 72824 (kept up 3/3) |
| 62700 | 60632 | 59065 (kept up 3/3) | 59973 (kept up 3/3) |
| 50400 | 48737 | 49236 (kept up 3/3) | 47430 (kept up 3/3) |
| 38000 | 36746 | 37204 (kept up 3/3) | 37034 (kept up 3/3) |
| 25700 | 24852 | 24445 (kept up 3/3) | 25036 (kept up 3/3) |
| 13300 | 12861 | 13020 (kept up 3/3) | 12991 (kept up 3/3) |
| 1000 | 967 | 947 (kept up 3/3) | 950 (kept up 3/3) |

- **Correctness (ramp-down runs):** 0 violations

Raw numbers: `capacity_runs.csv`, `rampdown_steps.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![rampdown_latency.png](rampdown_latency.png)
![rampdown_throughput.png](rampdown_throughput.png)
