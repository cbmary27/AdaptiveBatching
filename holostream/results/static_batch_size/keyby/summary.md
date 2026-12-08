# Experiment `keyby`

- **Pipeline:** `keyby` (Keyed stateful job: map (50 us) -> keyBy over 128 keys -> stateful worker x2 (200 us). Synthetic CPU work, ~113 B records.)
- **Baseline:** `static:32768`; **policies:** `static:8192`, `static:16384`, `static:65536`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** cde2b1d on batch-size-test
- **Config overrides (all policies):** EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static:32768` | 8740 ± 0 |  | 3 | 8740, 8740, 8740 |
| `static:8192` | 8740 ± 0 | +0.0% | 3 | 8740, 8740, 8740 |
| `static:16384` | 8740 ± 0 | +0.0% | 3 | 8740, 8740, 8740 |
| `static:65536` | 8740 ± 0 | +0.0% | 3 | 8740, 8740, 8740 |

- `static:8192` vs baseline: ranges of the reps **overlap**, so no clear difference

- `static:16384` vs baseline: ranges of the reps **overlap**, so no clear difference

- `static:65536` vs baseline: ranges of the reps **overlap**, so no clear difference

## Step 2: latency at a healthy rate

Constant input of **6100 records/s** = 70% of the baseline's mean capacity, 20 s warm-up, 60 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static:32768` | 161.2 ± 0.0 | 209.9 ± 2.4 | 227.3 ± 6.9 | 162.0 ± 0.7 |  | 3 | 3/3 | n/a |
| `static:8192` | 48.8 ± 0.6 | 64.0 ± 0.7 | 67.5 ± 0.0 | 49.4 ± 0.4 | -70.3% | 3 | 3/3 | n/a |
| `static:16384` | 87.9 ± 4.4 | 113.7 ± 3.5 | 120.6 ± 2.7 | 88.0 ± 4.1 | -46.9% | 3 | 3/3 | n/a |
| `static:65536` | 299.8 ± 3.4 | 390.4 ± 4.5 | 411.7 ± 9.3 | 302.3 ± 2.7 | +81.1% | 3 | 3/3 | n/a |

- `static:8192` vs baseline (p99): ranges of the reps do not overlap

- `static:16384` vs baseline (p99): ranges of the reps do not overlap

- `static:65536` vs baseline (p99): ranges of the reps do not overlap

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![latency.png](latency.png)
![latency_timeline.png](latency_timeline.png)
