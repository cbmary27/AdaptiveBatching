# Experiment `final-taxi-busy32k`

- **Pipeline:** `taxi` (NYC taxi trips: parse, clean, trip metrics, per-route stats (keyBy). Real work, records shrink 170 B -> 50 B.)
- **Baseline:** `static`; **policies:** `busy`
- **Setup:** node0 + node2 node3 node4, local: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node2: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node3: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node4: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz
- **Code:** 2e3ad1c on experiment-harness (+1 uncommitted changes)
- **Config overrides (all policies):** MaxBatchSize=32768
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | n/a |  | 0 |  |
| `busy` | n/a |  | 0 |  |

## Step 2: latency at a healthy rate

Constant input of **89100 records/s** = 70% of the baseline's mean capacity, 60 s warm-up, 120 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static` | 43.1 ± 1.0 | 76.7 ± 12.4 | 89.3 ± 8.9 | 46.5 ± 2.8 |  | 3 | 3/3 | 0 violations |
| `busy` | 33.1 ± 0.0 | 155.1 ± 8.0 | 204.6 ± 10.6 | 45.2 ± 1.0 | +129.1% | 3 | 3/3 | 0 violations |

- `busy` vs baseline (p99): ranges of the reps do not overlap

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![latency.png](latency.png)
![latency_timeline.png](latency_timeline.png)
![batch_sizes_busy.png](batch_sizes_busy.png)
