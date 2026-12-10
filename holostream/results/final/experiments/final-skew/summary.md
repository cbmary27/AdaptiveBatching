# Experiment `final-skew`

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
| `static` | 137870 ± 0 |  | 3 | 137870, 137870, 137870 |
| `batchadapt` | 156237 ± 15906 | +13.3% | 3 | 165420, 165420, 137870 |
| `busy` | 137900 ± 0 (lower bound) | +0.0% | 3 | 137900, 137900, 137900 |
| `timeout` | 156237 ± 15906 | +13.3% | 3 | 137870, 165420, 165420 |

- `batchadapt` vs baseline: ranges of the reps **overlap**, so no clear difference

- `busy` vs baseline: ranges of the reps do not overlap

- `timeout` vs baseline: ranges of the reps **overlap**, so no clear difference

## Step 2: latency at a healthy rate

Constant input of **96500 records/s** = 70% of the baseline's mean capacity, 60 s warm-up, 120 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static` | 31.0 ± 0.4 | 155.0 ± 3.1 | 212.7 ± 4.2 | 44.5 ± 0.3 |  | 3 | 3/3 | 0 violations |
| `batchadapt` | 23.0 ± 0.3 | 32.9 ± 0.4 | 59.1 ± 0.7 | 23.2 ± 0.3 | -72.2% | 3 | 3/3 | 0 violations |
| `busy` | 15.2 ± 0.2 | 33.1 ± 0.7 | 55.3 ± 0.0 | 17.4 ± 0.2 | -74.0% | 3 | 3/3 | 0 violations |
| `timeout` | 33.7 ± 0.0 | 44.5 ± 0.0 | 70.2 ± 0.0 | 34.1 ± 0.1 | -67.0% | 3 | 3/3 | 0 violations |

- `batchadapt` vs baseline (p99): ranges of the reps do not overlap

- `busy` vs baseline (p99): ranges of the reps do not overlap

- `timeout` vs baseline (p99): ranges of the reps do not overlap

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![latency.png](latency.png)
![latency_timeline.png](latency_timeline.png)
![batch_sizes_batchadapt.png](batch_sizes_batchadapt.png)
![batch_sizes_busy.png](batch_sizes_busy.png)
