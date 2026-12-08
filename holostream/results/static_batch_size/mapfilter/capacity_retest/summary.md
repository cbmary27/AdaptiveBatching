# Experiment `mapfilter-capacity-retest`

- **Pipeline:** `mapfilter` (Stateless map (100 us) -> filter keeping 50% (20 us). Synthetic CPU work, ~113 B records.)
- **Baseline:** `static:32768`; **policies:** `static:8192`, `static:16384`, `static:65536`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** cde2b1d on batch-size-test
- **Config overrides (all policies):** EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static:32768` | 9270 ± 0 |  | 3 | 9270, 9270, 9270 |
| `static:8192` | 9270 ± 0 | +0.0% | 3 | 9270, 9270, 9270 |
| `static:16384` | 9270 ± 0 | +0.0% | 3 | 9270, 9270, 9270 |
| `static:65536` | 9270 ± 0 | +0.0% | 3 | 9270, 9270, 9270 |

- `static:8192` vs baseline: ranges of the reps **overlap**, so no clear difference

- `static:16384` vs baseline: ranges of the reps **overlap**, so no clear difference

- `static:65536` vs baseline: ranges of the reps **overlap**, so no clear difference

## Step 2: latency at a healthy rate

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static:32768` | n/a | n/a | n/a | n/a |  | 0 | 0/0 | n/a |
| `static:8192` | n/a | n/a | n/a | n/a |  | 0 | 0/0 | n/a |
| `static:16384` | n/a | n/a | n/a | n/a |  | 0 | 0/0 | n/a |
| `static:65536` | n/a | n/a | n/a | n/a |  | 0 | 0/0 | n/a |

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
