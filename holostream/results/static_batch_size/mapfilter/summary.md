# Experiment `mapfilter`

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
| `static:32768` | 7013 ± 508 (lower bound) |  | 3 | 7600, 6720, 6720 |
| `static:8192` | 4700 ± 346 (lower bound) | -33.0% | 3 | 4500, 5100, 4500 |
| `static:16384` | 8740 ± 0 | +24.6% | 3 | 8740, 8740, 8740 |
| `static:65536` | 3263 ± 237 (lower bound) | -53.5% | 3 | 3400, 3400, 2990 |

- `static:8192` vs baseline: ranges of the reps do not overlap

- `static:16384` vs baseline: ranges of the reps do not overlap

- `static:65536` vs baseline: ranges of the reps do not overlap

## Step 2: latency at a healthy rate

Constant input of **4900 records/s** = 70% of the baseline's mean capacity, 20 s warm-up, 60 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static:32768` | 140.7 ± 11.8 | 200.5 ± 4.0 | 217.2 ± 11.2 | 141.1 ± 9.6 |  | 3 | 3/3 | n/a |
| `static:8192` | 45.4 ± 0.0 | 64.0 ± 0.7 | 72.1 ± 0.8 | 45.0 ± 0.3 | -66.8% | 3 | 3/3 | n/a |
| `static:16384` | 74.5 ± 1.5 | 112.1 ± 1.3 | 123.8 ± 1.4 | 74.5 ± 1.5 | -43.0% | 3 | 3/3 | n/a |
| `static:65536` | 268.0 ± 3.1 | 358.3 ± 4.1 | 370.4 ± 0.0 | 267.2 ± 3.1 | +70.5% | 3 | 3/3 | n/a |

- `static:8192` vs baseline (p99): ranges of the reps do not overlap

- `static:16384` vs baseline (p99): ranges of the reps do not overlap

- `static:65536` vs baseline (p99): ranges of the reps do not overlap

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![latency.png](latency.png)
![latency_timeline.png](latency_timeline.png)
