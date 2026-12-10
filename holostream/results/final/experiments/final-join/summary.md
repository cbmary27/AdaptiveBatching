# Experiment `final-join`

- **Pipeline:** `join` (Two taxi projections joined by replay ID; rates count both inputs)
- **Baseline:** `static`; **policies:** `batchadapt`, `busy`, `timeout`
- **Setup:** node0 + node2 node3 node4, local: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node2: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node3: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node4: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz
- **Code:** 2e3ad1c on experiment-harness (+1 uncommitted changes)
- **Config overrides (all policies):** MaxBatchSize=131072
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | 19570 ± 0 |  | 3 | 19570, 19570, 19570 |
| `batchadapt` | 17937 ± 1635 | -8.3% | 3 | 17940, 16300, 19570 |
| `busy` | 16847 ± 947 | -13.9% | 3 | 17940, 16300, 16300 |
| `timeout` | 19027 ± 941 | -2.8% | 3 | 19570, 17940, 19570 |

- `batchadapt` vs baseline: ranges of the reps **overlap**, so no clear difference

- `busy` vs baseline: ranges of the reps do not overlap

- `timeout` vs baseline: ranges of the reps **overlap**, so no clear difference

## Step 2: latency at a healthy rate

Constant input of **13700 records/s** = 70% of the baseline's mean capacity, 60 s warm-up, 120 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static` | 358.3 ± 4.1 | 460.5 ± 0.0 | 522.1 ± 11.9 | 357.3 ± 2.3 |  | 3 | 3/3 | 0 violations |
| `batchadapt` | 59.9 ± 0.0 | 89.6 ± 3.7 | 143.2 ± 79.5 | 57.4 ± 2.1 | -72.6% | 3 | 3/3 | 0 violations |
| `busy` | 31.4 ± 0.4 | 41.4 ± 1.3 | 161.9 ± 36.8 | 33.9 ± 0.9 | -69.0% | 3 | 3/3 | 0 violations |
| `timeout` | 151.9 ± 0.0 | 195.2 ± 2.2 | 230.0 ± 29.9 | 152.5 ± 1.3 | -56.0% | 3 | 3/3 | 0 violations |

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
