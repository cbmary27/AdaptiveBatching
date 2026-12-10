# Experiment `final-taxi3`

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
| `static` | 127280 ± 0 |  | 3 | 127280, 127280, 127280 |
| `batchadapt` | 133280 ± 7950 | +4.7% | 3 | 137870, 124100, 137870 |
| `busy` | 123740 ± 6131 | -2.8% | 3 | 116660, 127280, 127280 |
| `timeout` | 133280 ± 7950 | +4.7% | 3 | 124100, 137870, 137870 |

- `batchadapt` vs baseline: ranges of the reps **overlap**, so no clear difference

- `busy` vs baseline: ranges of the reps **overlap**, so no clear difference

- `timeout` vs baseline: ranges of the reps **overlap**, so no clear difference

## Step 2: latency at a healthy rate

Constant input of **89100 records/s** = 70% of the baseline's mean capacity, 60 s warm-up, 120 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static` | 43.3 ± 0.5 | 82.8 ± 1.0 | 94.5 ± 0.0 | 47.6 ± 0.7 |  | 3 | 3/3 | 0 violations |
| `batchadapt` | 45.0 ± 4.7 | 58.6 ± 6.5 | 77.1 ± 4.8 | 44.6 ± 4.0 | -18.4% | 3 | 3/3 | 0 violations |
| `busy` | 58.7 ± 10.7 | 135.4 ± 13.5 | 174.3 ± 22.1 | 63.0 ± 9.3 | +84.6% | 3 | 3/3 | 0 violations |
| `timeout` | 41.9 ± 0.0 | 53.2 ± 0.0 | 75.0 ± 0.9 | 41.6 ± 0.2 | -20.6% | 3 | 3/3 | 0 violations |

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
