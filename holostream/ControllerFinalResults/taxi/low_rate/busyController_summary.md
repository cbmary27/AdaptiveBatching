# Experiment `taxi-rampdown`

- **Pipeline:** `taxi` (NYC taxi trips: parse, clean, trip metrics, per-route stats (keyBy). Real work, records shrink 170 B -> 50 B.)
- **Baseline:** `static`; **policies:** `busy`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node1: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node2: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node3: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node4: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz
- **Code:** a6acf65 on low-rate-harness
- **Config overrides (all policies):** none
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | n/a |  | 0 |  |
| `busy` | n/a |  | 0 |  |

## Step 2: ramp-down from the healthy rate

One run per policy and rep: warm-up 60 s at 86600 rec/s, then 9 steps of 30 s from 86600 down to 10000 rec/s (no restart between steps). Each step is measured after its first 10 s: percentiles over every record (2% histogram buckets), mean ± sample std over the reps, % vs `static` in brackets.

### p50 latency (ms)

| rate (rec/s) | `static` | `busy` |
|---|---|---|
| 86600 | 47.9 ± 1.4 | 32.0 ± 0.4 (-33.2%) |
| 77000 | 50.1 ± 1.0 | 24.2 ± 0.3 (-51.6%) |
| 67400 | 46.9 ± 0.5 | 21.0 ± 0.0 (-55.3%) |
| 57900 | 55.0 ± 0.6 | 20.0 ± 0.2 (-63.6%) |
| 48300 | 65.7 ± 0.8 | 19.8 ± 0.0 (-69.9%) |
| 38700 | 72.5 ± 0.8 | 18.6 ± 0.0 (-74.3%) |
| 29200 | 90.8 ± 0.0 | 18.3 ± 0.0 (-79.9%) |
| 19600 | 117.5 ± 4.0 | 17.7 ± 0.2 (-85.0%) |
| 10000 | 161.4 ± 9.6 | 24.1 ± 0.0 (-85.1%) |

### p99 latency (ms)

| rate (rec/s) | `static` | `busy` |
|---|---|---|
| 86600 | 78.6 ± 3.5 | 64.8 ± 1.3 (-17.5%) |
| 77000 | 76.5 ± 3.5 | 63.3 ± 19.3 (-17.3%) |
| 67400 | 76.0 ± 4.5 | 44.5 ± 1.5 (-41.5%) |
| 57900 | 85.0 ± 1.0 | 362.0 ± 281.0 (+325.9%) |
| 48300 | 98.3 ± 3.9 | 85.7 ± 6.0 (-12.8%) |
| 38700 | 112.9 ± 0.0 | 30.2 ± 1.4 (-73.3%) |
| 29200 | 136.7 ± 3.1 | 33.3 ± 1.7 (-75.6%) |
| 19600 | 175.7 ± 5.3 | 28.6 ± 0.3 (-83.7%) |
| 10000 | 278.8 ± 3.2 | 31.0 ± 0.7 (-88.9%) |

### mean latency (ms)

| rate (rec/s) | `static` | `busy` |
|---|---|---|
| 86600 | 49.0 ± 1.4 | 33.0 ± 0.6 (-32.6%) |
| 77000 | 50.1 ± 0.5 | 26.0 ± 0.5 (-48.1%) |
| 67400 | 48.5 ± 0.6 | 22.2 ± 0.2 (-54.2%) |
| 57900 | 56.0 ± 0.4 | 53.0 ± 28.1 (-5.3%) |
| 48300 | 66.7 ± 1.2 | 25.7 ± 0.4 (-61.5%) |
| 38700 | 73.1 ± 0.5 | 20.0 ± 0.1 (-72.7%) |
| 29200 | 90.8 ± 0.4 | 20.0 ± 0.1 (-78.0%) |
| 19600 | 119.9 ± 3.6 | 19.9 ± 0.2 (-83.4%) |
| 10000 | 169.3 ± 9.1 | 21.9 ± 0.2 (-87.0%) |

### Throughput

Sink rate in rec/s (expected = rate x selectivity 0.967), and in how many reps the step kept up (sink ≥ 95% of expected, p50 not growing, median p50 ≤ 2000 ms).

| rate (rec/s) | expected | `static` | `busy` |
|---|---|---|---|
| 86600 | 83742 | 83971 (kept up 3/3) | 83888 (kept up 3/3) |
| 77000 | 74459 | 74612 (kept up 3/3) | 74635 (kept up 3/3) |
| 67400 | 65176 | 65324 (kept up 3/3) | 65247 (kept up 3/3) |
| 57900 | 55988 | 56116 (kept up 3/3) | 56079 (kept up 3/3) |
| 48300 | 46708 | 46809 (kept up 3/3) | 46787 (kept up 3/3) |
| 38700 | 37423 | 37528 (kept up 3/3) | 37477 (kept up 3/3) |
| 29200 | 28236 | 28287 (kept up 3/3) | 28310 (kept up 3/3) |
| 19600 | 18953 | 19001 (kept up 3/3) | 19019 (kept up 3/3) |
| 10000 | 9670 | 9366 (kept up 3/3) | 9707 (kept up 3/3) |

- **Correctness (ramp-down runs):** 0 violations

Raw numbers: `capacity_runs.csv`, `rampdown_steps.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.
