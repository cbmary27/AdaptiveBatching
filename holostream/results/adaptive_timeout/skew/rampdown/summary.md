# Experiment `skew-rampdown`

- **Pipeline:** `skew` (Sensor readings, 80% from one hot device: parse x2, keyBy device, aggregate x3 (running stats, anomalies))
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

One run per policy and rep: warm-up 60 s at 106200 rec/s, then 9 steps of 30 s from 106200 down to 1000 rec/s (no restart between steps). Each step is measured after its first 10 s: percentiles over every record (2% histogram buckets), mean ± sample std over the reps, % vs `static` in brackets.

### p50 latency (ms)

| rate (rec/s) | `static` | `timeout` |
|---|---|---|
| 106200 | 34.9 ± 0.4 | 36.8 ± 0.4 (+5.4%) |
| 93000 | 36.0 ± 0.4 | 37.2 ± 0.0 (+3.4%) |
| 79900 | 37.2 ± 0.0 | 37.2 ± 0.0 (+0.0%) |
| 66800 | 38.7 ± 0.0 | 37.2 ± 0.0 (-3.9%) |
| 53600 | 44.5 ± 0.0 | 38.0 ± 0.0 (-14.7%) |
| 40400 | 49.8 ± 0.6 | 43.6 ± 0.0 (-12.4%) |
| 27300 | 67.5 ± 0.0 | 45.4 ± 0.0 (-32.7%) |
| 14200 | 112.9 ± 0.0 | 58.7 ± 0.0 (-48.0%) |
| 1000 | 508.4 ± 0.0 | 292.0 ± 0.0 (-42.6%) |

### p99 latency (ms)

| rate (rec/s) | `static` | `timeout` |
|---|---|---|
| 106200 | 211.3 ± 2.4 | 85.6 ± 21.8 (-59.5%) |
| 93000 | 239.6 ± 0.0 | 69.3 ± 1.6 (-71.1%) |
| 79900 | 273.4 ± 3.1 | 63.6 ± 0.0 (-76.7%) |
| 66800 | 316.2 ± 10.7 | 57.6 ± 0.0 (-81.8%) |
| 53600 | 326.8 ± 7.5 | 58.3 ± 0.7 (-82.1%) |
| 40400 | 395.6 ± 4.5 | 65.3 ± 0.8 (-83.5%) |
| 27300 | 425.4 ± 0.0 | 85.5 ± 0.0 (-79.9%) |
| 14200 | 433.9 ± 0.0 | 143.2 ± 0.0 (-67.0%) |
| 1000 | 619.8 ± 0.0 | 479.1 ± 0.0 (-22.7%) |

### mean latency (ms)

| rate (rec/s) | `static` | `timeout` |
|---|---|---|
| 106200 | 50.0 ± 0.8 | 38.8 ± 0.9 (-22.4%) |
| 93000 | 52.0 ± 0.5 | 38.0 ± 0.2 (-26.9%) |
| 79900 | 55.7 ± 0.2 | 37.8 ± 0.2 (-32.1%) |
| 66800 | 60.4 ± 0.2 | 38.1 ± 0.0 (-37.0%) |
| 53600 | 65.4 ± 0.3 | 39.9 ± 0.0 (-38.9%) |
| 40400 | 79.2 ± 0.6 | 43.3 ± 0.0 (-45.4%) |
| 27300 | 96.2 ± 3.3 | 47.5 ± 0.1 (-50.6%) |
| 14200 | 135.8 ± 1.7 | 62.4 ± 0.1 (-54.1%) |
| 1000 | 503.8 ± 4.9 | 291.9 ± 0.8 (-42.1%) |

### Throughput

Sink rate in rec/s (expected = rate x selectivity 1.000), and in how many reps the step kept up (sink ≥ 95% of expected, p50 not growing, median p50 ≤ 2000 ms).

| rate (rec/s) | expected | `static` | `timeout` |
|---|---|---|---|
| 106200 | 106146 | 106488 (kept up 3/3) | 106371 (kept up 3/3) |
| 93000 | 92956 | 93184 (kept up 3/3) | 93249 (kept up 3/3) |
| 79900 | 79859 | 80177 (kept up 3/3) | 80083 (kept up 3/3) |
| 66800 | 66768 | 67119 (kept up 3/3) | 66986 (kept up 3/3) |
| 53600 | 53573 | 53915 (kept up 3/3) | 53798 (kept up 3/3) |
| 40400 | 40380 | 39362 (kept up 3/3) | 40534 (kept up 3/3) |
| 27300 | 27286 | 27630 (kept up 3/3) | 26177 (kept up 3/3) |
| 14200 | 14193 | 13855 (kept up 3/3) | 14418 (kept up 3/3) |
| 1000 | 1000 | 991 (kept up 3/3) | 1021 (kept up 3/3) |

- **Correctness (ramp-down runs):** 0 violations

Raw numbers: `capacity_runs.csv`, `rampdown_steps.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![rampdown_latency.png](rampdown_latency.png)
![rampdown_throughput.png](rampdown_throughput.png)
