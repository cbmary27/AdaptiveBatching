# Experiment `join-capacity-3reps`

- **Pipeline:** `join` (Two taxi projections joined by replay ID; rates count both inputs)
- **Baseline:** `static`; **policies:** `busy`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node1: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node2: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node3: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node4: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz
- **Code:** ab505e5 on low-rate-harness
- **Config overrides (all policies):** none
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | 17393 ± 947 |  | 3 | 17940, 16300, 17940 |
| `busy` | 15213 ± 941 | -12.5% | 3 | 14670, 14670, 16300 |

- `busy` vs baseline: ranges of the reps **overlap**, so no clear difference

## Step 2: latency at a healthy rate

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static` | n/a | n/a | n/a | n/a |  | 0 | 0/0 | n/a |
| `busy` | n/a | n/a | n/a | n/a |  | 0 | 0/0 | n/a |

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
