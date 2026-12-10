# Experiment `final-rampdown-taxi`

- **Pipeline:** `taxi` (NYC taxi trips: parse, clean, trip metrics, per-route stats (keyBy). Real work, records shrink 170 B -> 50 B.)
- **Baseline:** `static`; **policies:** `batchadapt`, `busy`, `timeout`
- **Setup:** node0 + node2 node3 node4, local: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node2: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node3: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node4: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz
- **Code:** 2e3ad1c on experiment-harness (+1 uncommitted changes)
- **Config overrides (all policies):** MaxBatchSize=131072
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | n/a |  | 0 |  |
| `batchadapt` | n/a |  | 0 |  |
| `busy` | n/a |  | 0 |  |
| `timeout` | n/a |  | 0 |  |

## Step 2: ramp-down from the healthy rate

One run per policy and rep: warm-up 60 s at 89100 rec/s, then 9 steps of 30 s from 89100 down to 10000 rec/s (no restart between steps). Each step is measured after its first 10 s: percentiles over every record (2% histogram buckets), mean ± sample std over the reps, % vs `static` in brackets.

### p50 latency (ms)

| rate (rec/s) | `static` | `batchadapt` | `busy` | `timeout` |
|---|---|---|---|---|
| 89100 | 42.3 ± 2.4 | 45.0 ± 4.7 (+6.4%) | 56.4 ± 10.3 (+33.4%) | 41.9 ± 0.0 (-0.8%) |
| 79200 | 42.5 ± 1.9 | 46.0 ± 0.5 (+8.2%) | 54.6 ± 10.2 (+28.4%) | 42.8 ± 0.0 (+0.6%) |
| 69300 | 44.8 ± 1.0 | 39.8 ± 0.5 (-11.2%) | 39.8 ± 1.6 (-11.2%) | 43.6 ± 0.0 (-2.6%) |
| 59400 | 47.6 ± 3.5 | 34.2 ± 1.4 (-28.2%) | 30.7 ± 3.6 (-35.6%) | 44.5 ± 0.0 (-6.6%) |
| 49600 | 50.9 ± 4.8 | 33.3 ± 0.8 (-34.6%) | 25.4 ± 3.7 (-50.1%) | 47.2 ± 0.0 (-7.3%) |
| 39700 | 61.3 ± 6.1 | 30.6 ± 1.0 (-50.1%) | 19.0 ± 0.0 (-69.0%) | 50.1 ± 0.0 (-18.2%) |
| 29800 | 74.4 ± 9.4 | 28.6 ± 0.3 (-61.6%) | 18.3 ± 0.0 (-75.5%) | 50.1 ± 0.0 (-32.6%) |
| 19900 | 104.9 ± 14.0 | 29.0 ± 1.9 (-72.3%) | 17.6 ± 0.0 (-83.3%) | 56.1 ± 0.6 (-46.6%) |
| 10000 | 207.4 ± 41.0 | 33.7 ± 0.0 (-83.7%) | 23.2 ± 0.5 (-88.8%) | 68.8 ± 0.0 (-66.8%) |

### p99 latency (ms)

| rate (rec/s) | `static` | `batchadapt` | `busy` | `timeout` |
|---|---|---|---|---|
| 89100 | 94.5 ± 0.0 | 75.6 ± 5.2 (-20.0%) | 95.6 ± 17.8 (+1.2%) | 75.0 ± 0.9 (-20.6%) |
| 79200 | 81.2 ± 1.8 | 74.0 ± 0.8 (-8.8%) | 89.5 ± 11.8 (+10.3%) | 71.1 ± 0.8 (-12.4%) |
| 69300 | 101.6 ± 3.1 | 66.6 ± 1.5 (-34.5%) | 72.2 ± 5.0 (-29.0%) | 66.6 ± 2.0 (-34.5%) |
| 59400 | 124.6 ± 0.0 | 54.3 ± 2.2 (-56.4%) | 591.8 ± 6.7 (+374.9%) | 66.1 ± 0.0 (-46.9%) |
| 49600 | 107.9 ± 4.9 | 49.5 ± 1.1 (-54.1%) | 150.4 ± 15.1 (+39.5%) | 66.7 ± 5.5 (-38.1%) |
| 39700 | 151.9 ± 0.0 | 43.9 ± 1.0 (-71.1%) | 32.2 ± 1.9 (-78.8%) | 64.8 ± 0.0 (-57.3%) |
| 29800 | 224.3 ± 5.2 | 45.5 ± 3.6 (-79.7%) | 31.8 ± 1.9 (-85.8%) | 66.6 ± 1.5 (-70.3%) |
| 19900 | 239.6 ± 0.0 | 39.8 ± 1.2 (-83.4%) | 29.0 ± 0.3 (-87.9%) | 73.5 ± 0.8 (-69.3%) |
| 10000 | 463.6 ± 10.5 | 47.2 ± 0.0 (-89.8%) | 37.0 ± 0.4 (-92.0%) | 100.2 ± 0.0 (-78.4%) |

### mean latency (ms)

| rate (rec/s) | `static` | `batchadapt` | `busy` | `timeout` |
|---|---|---|---|---|
| 89100 | 47.4 ± 1.2 | 44.9 ± 3.8 (-5.3%) | 54.2 ± 9.1 (+14.3%) | 41.7 ± 0.2 (-12.2%) |
| 79200 | 44.9 ± 1.4 | 45.5 ± 0.5 (+1.3%) | 52.2 ± 9.0 (+16.2%) | 42.4 ± 0.1 (-5.5%) |
| 69300 | 50.6 ± 1.6 | 40.3 ± 0.8 (-20.3%) | 39.7 ± 1.3 (-21.6%) | 43.7 ± 0.0 (-13.7%) |
| 59400 | 55.7 ± 2.3 | 35.2 ± 1.0 (-36.8%) | 84.1 ± 4.8 (+50.9%) | 45.1 ± 0.2 (-19.0%) |
| 49600 | 55.9 ± 3.1 | 33.8 ± 0.4 (-39.5%) | 35.4 ± 0.9 (-36.7%) | 47.0 ± 0.1 (-15.8%) |
| 39700 | 71.3 ± 4.9 | 31.7 ± 1.3 (-55.6%) | 20.3 ± 0.2 (-71.6%) | 48.9 ± 0.1 (-31.4%) |
| 29800 | 86.4 ± 5.7 | 30.3 ± 0.2 (-65.0%) | 20.0 ± 0.0 (-76.8%) | 50.5 ± 0.1 (-41.5%) |
| 19900 | 112.7 ± 12.4 | 30.2 ± 0.8 (-73.2%) | 19.8 ± 0.1 (-82.5%) | 54.9 ± 0.1 (-51.3%) |
| 10000 | 235.8 ± 28.6 | 32.6 ± 0.4 (-86.2%) | 21.7 ± 0.3 (-90.8%) | 69.3 ± 0.0 (-70.6%) |

### Throughput

Sink rate in rec/s (expected = rate x selectivity 0.967), and in how many reps the step kept up (sink ≥ 95% of expected, p50 not growing, median p50 ≤ 2000 ms).

| rate (rec/s) | expected | `static` | `batchadapt` | `busy` | `timeout` |
|---|---|---|---|---|---|
| 89100 | 86162 | 86368 (kept up 3/3) | 86336 (kept up 3/3) | 86296 (kept up 3/3) | 86521 (kept up 3/3) |
| 79200 | 76585 | 76791 (kept up 3/3) | 76769 (kept up 3/3) | 76789 (kept up 3/3) | 76886 (kept up 3/3) |
| 69300 | 67013 | 67161 (kept up 3/3) | 67207 (kept up 3/3) | 67215 (kept up 3/3) | 67204 (kept up 3/3) |
| 59400 | 57441 | 57571 (kept up 3/3) | 57562 (kept up 3/3) | 57752 (kept up 3/3) | 57687 (kept up 3/3) |
| 49600 | 47963 | 48169 (kept up 3/3) | 48078 (kept up 3/3) | 48056 (kept up 3/3) | 48199 (kept up 3/3) |
| 39700 | 38390 | 38481 (kept up 3/3) | 38486 (kept up 3/3) | 38450 (kept up 3/3) | 37335 (kept up 3/3) |
| 29800 | 28817 | 28407 (kept up 3/3) | 28902 (kept up 3/3) | 28874 (kept up 3/3) | 29009 (kept up 3/3) |
| 19900 | 19243 | 18980 (kept up 3/3) | 19291 (kept up 3/3) | 19289 (kept up 3/3) | 19384 (kept up 3/3) |
| 10000 | 9670 | 9528 (kept up 3/3) | 9696 (kept up 3/3) | 9700 (kept up 3/3) | 9748 (kept up 3/3) |

- **Correctness (ramp-down runs):** 0 violations

Raw numbers: `capacity_runs.csv`, `rampdown_steps.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![rampdown_latency.png](rampdown_latency.png)
![rampdown_throughput.png](rampdown_throughput.png)
