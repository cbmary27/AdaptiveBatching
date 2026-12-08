# Experiment `taxi-busy-5m`

- **Pipeline:** `taxi` (NYC taxi trips: parse, clean, trip metrics, per-route stats (keyBy). Real work, records shrink 170 B -> 50 B.)
- **Baseline:** `static`; **policies:** `busy`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node1: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node2: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node3: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node4: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz
- **Code:** 23f7504 on experiment-harness
- **Config overrides (all policies):** none
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | 123740 ± 6131 |  | 3 | 127280, 116660, 127280 |
| `busy` | 127280 ± 0 | +2.9% | 3 | 127280, 127280, 127280 |

- `busy` vs baseline: ranges of the reps **overlap**, so no clear difference

## Step 2: latency at a healthy rate

Constant input of **86600 records/s** = 70% of the baseline's mean capacity, 30 s warm-up, 120 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static` | 49.1 ± 1.0 | 64.0 ± 0.7 | 82.2 ± 0.0 | 50.0 ± 0.6 |  | 3 | 3/3 | 0 violations |
| `busy` | 31.4 ± 0.7 | 66.2 ± 3.5 | 87.2 ± 12.2 | 34.4 ± 1.2 | +6.1% | 3 | 3/3 | 0 violations |

- `busy` vs baseline (p99): ranges of the reps **overlap**, so no clear difference

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.
