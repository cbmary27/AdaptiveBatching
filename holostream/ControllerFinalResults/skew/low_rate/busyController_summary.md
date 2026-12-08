# Experiment `skew-work300-rampdown`

- **Pipeline:** `skew` (Sensor readings, 80% from one hot device: parse x2, keyBy device, aggregate x3 (running stats, anomalies))
- **Baseline:** `static`; **policies:** `busy`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node1: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node2: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node3: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node4: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz
- **Code:** ab505e5 on low-rate-harness
- **Config overrides (all policies):** none
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | n/a |  | 0 |  |
| `busy` | n/a |  | 0 |  |

## Step 2: ramp-down from the healthy rate

One run per policy and rep: warm-up 60 s at 106000 rec/s, then 9 steps of 30 s from 106000 down to 10000 rec/s (no restart between steps). Each step is measured after its first 10 s: percentiles over every record (2% histogram buckets), mean ± sample std over the reps, % vs `static` in brackets.

### p50 latency (ms)

| rate (rec/s) | `static` | `busy` |
|---|---|---|
| 106000 | 33.1 ± 0.0 | 25.6 ± 0.5 (-22.7%) |
| 94000 | 35.1 ± 0.0 | 25.2 ± 0.3 (-28.1%) |
| 82000 | 37.0 ± 0.4 | 24.7 ± 0.3 (-33.1%) |
| 70000 | 39.5 ± 0.0 | 25.2 ± 0.3 (-36.2%) |
| 58000 | 43.6 ± 0.9 | 25.6 ± 0.0 (-41.4%) |
| 46000 | 53.2 ± 1.1 | 15.8 ± 0.2 (-70.3%) |
| 34000 | 65.3 ± 0.8 | 13.2 ± 0.2 (-79.8%) |
| 22000 | 90.2 ± 2.7 | 12.5 ± 0.0 (-86.1%) |
| 10000 | 178.0 ± 3.5 | 13.4 ± 0.2 (-92.5%) |

### p99 latency (ms)

| rate (rec/s) | `static` | `busy` |
|---|---|---|
| 106000 | 208.6 ± 4.1 | 70.2 ± 0.0 (-66.4%) |
| 94000 | 212.7 ± 4.2 | 64.0 ± 0.7 (-69.9%) |
| 82000 | 335.5 ± 6.6 | 56.5 ± 2.0 (-83.2%) |
| 70000 | 318.2 ± 3.6 | 48.8 ± 1.5 (-84.7%) |
| 58000 | 268.1 ± 8.1 | 44.8 ± 1.4 (-83.3%) |
| 46000 | 390.4 ± 4.5 | 32.9 ± 0.4 (-91.6%) |
| 34000 | 400.9 ± 7.9 | 33.1 ± 0.0 (-91.8%) |
| 22000 | 403.6 ± 9.2 | 42.5 ± 0.5 (-89.5%) |
| 10000 | 417.3 ± 16.5 | 80.6 ± 0.0 (-80.7%) |

### mean latency (ms)

| rate (rec/s) | `static` | `busy` |
|---|---|---|
| 106000 | 47.0 ± 0.3 | 27.6 ± 0.4 (-41.3%) |
| 94000 | 48.0 ± 0.3 | 27.1 ± 0.2 (-43.6%) |
| 82000 | 55.5 ± 0.4 | 25.6 ± 0.3 (-53.9%) |
| 70000 | 59.6 ± 0.3 | 25.9 ± 0.5 (-56.5%) |
| 58000 | 58.6 ± 0.8 | 26.3 ± 0.3 (-55.1%) |
| 46000 | 76.2 ± 0.5 | 18.0 ± 0.1 (-76.4%) |
| 34000 | 95.6 ± 1.6 | 15.2 ± 0.0 (-84.1%) |
| 22000 | 116.4 ± 3.9 | 15.9 ± 0.0 (-86.3%) |
| 10000 | 188.0 ± 4.7 | 20.0 ± 0.1 (-89.4%) |

### Throughput

Sink rate in rec/s (expected = rate x selectivity 1.000), and in how many reps the step kept up (sink ≥ 95% of expected, p50 not growing, median p50 ≤ 2000 ms).

| rate (rec/s) | expected | `static` | `busy` |
|---|---|---|---|
| 106000 | 105946 | 106229 (kept up 3/3) | 106093 (kept up 3/3) |
| 94000 | 93954 | 94213 (kept up 3/3) | 94001 (kept up 3/3) |
| 82000 | 81959 | 82200 (kept up 3/3) | 82040 (kept up 3/3) |
| 70000 | 69966 | 70137 (kept up 3/3) | 70039 (kept up 3/3) |
| 58000 | 57972 | 58166 (kept up 3/3) | 58087 (kept up 3/3) |
| 46000 | 45977 | 46079 (kept up 3/3) | 46027 (kept up 3/3) |
| 34000 | 33983 | 34071 (kept up 3/3) | 34039 (kept up 3/3) |
| 22000 | 21990 | 22041 (kept up 3/3) | 22038 (kept up 3/3) |
| 10000 | 9995 | 9853 (kept up 3/3) | 10027 (kept up 3/3) |

- **Correctness (ramp-down runs):** 0 violations

Raw numbers: `capacity_runs.csv`, `rampdown_steps.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![rampdown_latency.png](rampdown_latency.png)
![rampdown_throughput.png](rampdown_throughput.png)
