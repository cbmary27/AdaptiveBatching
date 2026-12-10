# Experiment `final-rampdown-skew`

- **Pipeline:** `skew` (Sensor readings, 80% from one hot device: parse x2, keyBy device, aggregate x3 (running stats, anomalies))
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

One run per policy and rep: warm-up 60 s at 96500 rec/s, then 9 steps of 30 s from 96500 down to 10000 rec/s (no restart between steps). Each step is measured after its first 10 s: percentiles over every record (2% histogram buckets), mean ± sample std over the reps, % vs `static` in brackets.

### p50 latency (ms)

| rate (rec/s) | `static` | `batchadapt` | `busy` | `timeout` |
|---|---|---|---|---|
| 96500 | 30.8 ± 0.4 | 23.0 ± 0.3 (-25.2%) | 15.4 ± 0.2 (-50.0%) | 33.7 ± 0.0 (+9.7%) |
| 85700 | 34.0 ± 0.4 | 23.3 ± 0.3 (-31.4%) | 14.9 ± 0.2 (-56.2%) | 34.4 ± 0.0 (+1.3%) |
| 74900 | 35.6 ± 0.4 | 22.8 ± 0.3 (-35.7%) | 14.2 ± 0.2 (-60.1%) | 34.4 ± 0.0 (-3.3%) |
| 64100 | 40.6 ± 1.2 | 22.7 ± 0.0 (-44.1%) | 13.7 ± 0.2 (-66.4%) | 35.1 ± 0.0 (-13.6%) |
| 53200 | 44.5 ± 0.0 | 22.2 ± 0.0 (-50.0%) | 13.2 ± 0.2 (-70.3%) | 36.5 ± 0.0 (-18.0%) |
| 42400 | 53.9 ± 0.6 | 22.0 ± 0.2 (-59.2%) | 12.7 ± 0.1 (-76.4%) | 42.8 ± 0.0 (-20.6%) |
| 31600 | 67.5 ± 1.3 | 21.8 ± 0.0 (-67.7%) | 12.4 ± 0.1 (-81.5%) | 43.6 ± 0.0 (-35.3%) |
| 20800 | 87.2 ± 11.0 | 21.4 ± 0.0 (-75.5%) | 12.1 ± 0.1 (-86.1%) | 51.1 ± 0.0 (-41.4%) |
| 10000 | 159.8 ± 19.0 | 20.8 ± 0.2 (-87.0%) | 13.0 ± 0.0 (-91.8%) | 75.5 ± 0.9 (-52.8%) |

### p99 latency (ms)

| rate (rec/s) | `static` | `batchadapt` | `busy` | `timeout` |
|---|---|---|---|---|
| 96500 | 209.9 ± 2.4 | 59.5 ± 1.4 (-71.7%) | 56.1 ± 1.3 (-73.3%) | 71.1 ± 0.8 (-66.1%) |
| 85700 | 322.5 ± 6.4 | 55.3 ± 1.1 (-82.8%) | 49.8 ± 0.6 (-84.6%) | 67.9 ± 2.1 (-78.9%) |
| 74900 | 320.4 ± 9.6 | 47.9 ± 0.5 (-85.1%) | 42.5 ± 0.5 (-86.7%) | 61.1 ± 0.0 (-80.9%) |
| 64100 | 292.2 ± 11.6 | 42.5 ± 0.5 (-85.5%) | 36.8 ± 1.1 (-87.4%) | 58.7 ± 2.0 (-79.9%) |
| 53200 | 342.2 ± 6.8 | 38.0 ± 0.8 (-88.9%) | 32.4 ± 0.6 (-90.5%) | 58.7 ± 0.0 (-82.8%) |
| 42400 | 382.8 ± 4.4 | 37.6 ± 2.8 (-90.2%) | 32.2 ± 0.4 (-91.6%) | 64.8 ± 0.0 (-83.1%) |
| 31600 | 398.3 ± 4.5 | 41.4 ± 0.5 (-89.6%) | 33.7 ± 0.0 (-91.5%) | 77.5 ± 0.0 (-80.5%) |
| 20800 | 398.4 ± 12.0 | 51.1 ± 0.0 (-87.2%) | 43.6 ± 0.0 (-89.0%) | 104.3 ± 0.0 (-73.8%) |
| 10000 | 411.6 ± 4.7 | 82.2 ± 0.0 (-80.0%) | 80.6 ± 0.0 (-80.4%) | 205.8 ± 2.4 (-50.0%) |

### mean latency (ms)

| rate (rec/s) | `static` | `batchadapt` | `busy` | `timeout` |
|---|---|---|---|---|
| 96500 | 44.1 ± 0.1 | 23.4 ± 0.3 (-46.8%) | 17.4 ± 0.1 (-60.5%) | 34.2 ± 0.1 (-22.4%) |
| 85700 | 49.8 ± 0.3 | 23.6 ± 0.1 (-52.6%) | 16.8 ± 0.3 (-66.4%) | 34.7 ± 0.1 (-30.3%) |
| 74900 | 54.8 ± 0.8 | 22.6 ± 0.5 (-58.8%) | 16.0 ± 0.2 (-70.8%) | 34.9 ± 0.0 (-36.3%) |
| 64100 | 57.0 ± 0.2 | 22.3 ± 0.2 (-60.9%) | 15.2 ± 0.1 (-73.4%) | 36.1 ± 0.0 (-36.6%) |
| 53200 | 62.2 ± 1.0 | 21.7 ± 0.1 (-65.0%) | 14.8 ± 0.1 (-76.2%) | 38.9 ± 0.0 (-37.5%) |
| 42400 | 77.3 ± 2.3 | 21.3 ± 0.4 (-72.4%) | 14.7 ± 0.1 (-81.0%) | 41.5 ± 0.1 (-46.2%) |
| 31600 | 97.1 ± 1.3 | 21.9 ± 0.5 (-77.4%) | 14.9 ± 0.1 (-84.7%) | 44.9 ± 0.0 (-53.7%) |
| 20800 | 112.7 ± 12.0 | 21.9 ± 0.3 (-80.6%) | 15.8 ± 0.1 (-86.0%) | 50.9 ± 0.0 (-54.8%) |
| 10000 | 174.9 ± 17.3 | 23.9 ± 0.1 (-86.3%) | 19.6 ± 0.0 (-88.8%) | 79.2 ± 0.0 (-54.7%) |

### Throughput

Sink rate in rec/s (expected = rate x selectivity 1.000), and in how many reps the step kept up (sink ≥ 95% of expected, p50 not growing, median p50 ≤ 2000 ms).

| rate (rec/s) | expected | `static` | `batchadapt` | `busy` | `timeout` |
|---|---|---|---|---|---|
| 96500 | 96453 | 96643 (kept up 3/3) | 96615 (kept up 3/3) | 96559 (kept up 3/3) | 96700 (kept up 3/3) |
| 85700 | 85658 | 85891 (kept up 3/3) | 85849 (kept up 3/3) | 85718 (kept up 3/3) | 85962 (kept up 3/3) |
| 74900 | 74862 | 75069 (kept up 3/3) | 75048 (kept up 3/3) | 74975 (kept up 3/3) | 75117 (kept up 3/3) |
| 64100 | 64068 | 64226 (kept up 3/3) | 64180 (kept up 3/3) | 64119 (kept up 3/3) | 64286 (kept up 3/3) |
| 53200 | 53173 | 53309 (kept up 3/3) | 53333 (kept up 3/3) | 53232 (kept up 3/3) | 53377 (kept up 3/3) |
| 42400 | 42380 | 42513 (kept up 3/3) | 42488 (kept up 3/3) | 42431 (kept up 3/3) | 42606 (kept up 3/3) |
| 31600 | 31584 | 31672 (kept up 3/3) | 31656 (kept up 3/3) | 31654 (kept up 3/3) | 30200 (kept up 3/3) |
| 20800 | 20790 | 20829 (kept up 3/3) | 20838 (kept up 3/3) | 20829 (kept up 3/3) | 21034 (kept up 3/3) |
| 10000 | 9995 | 10011 (kept up 3/3) | 10017 (kept up 3/3) | 10020 (kept up 3/3) | 9889 (kept up 3/3) |

- **Correctness (ramp-down runs):** 0 violations

Raw numbers: `capacity_runs.csv`, `rampdown_steps.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![rampdown_latency.png](rampdown_latency.png)
![rampdown_throughput.png](rampdown_throughput.png)
