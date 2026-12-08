# Experiment `taxi`

- **Pipeline:** `taxi` (NYC taxi trips: parse, clean, trip metrics, per-route stats (keyBy). Real work, records shrink 170 B -> 50 B.)
- **Baseline:** `static:32768`; **policies:** `static:8192`, `static:16384`, `static:65536`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** cde2b1d on batch-size-test
- **Config overrides (all policies):** EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static:32768` | 131010 ± 0 |  | 3 | 131010, 131010, 131010 |
| `static:8192` | 131010 ± 0 | +0.0% | 3 | 131010, 131010, 131010 |
| `static:16384` | 131010 ± 0 | +0.0% | 3 | 131010, 131010, 131010 |
| `static:65536` | 131010 ± 0 | +0.0% | 3 | 131010, 131010, 131010 |

- `static:8192` vs baseline: ranges of the reps **overlap**, so no clear difference

- `static:16384` vs baseline: ranges of the reps **overlap**, so no clear difference

- `static:65536` vs baseline: ranges of the reps **overlap**, so no clear difference

## Step 2: latency at a healthy rate

Constant input of **91700 records/s** = 70% of the baseline's mean capacity, 20 s warm-up, 60 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static:32768` | 44.5 ± 2.3 | 77.1 ± 5.9 | 102.4 ± 6.1 | 47.2 ± 2.4 |  | 3 | 3/3 | 0 violations |
| `static:8192` | 27.7 ± 0.0 | 60.7 ± 1.8 | 89.6 ± 2.7 | 31.3 ± 0.1 | -12.4% | 3 | 3/3 | 0 violations |
| `static:16384` | 33.5 ± 1.0 | 65.4 ± 5.2 | 88.5 ± 4.4 | 37.0 ± 1.8 | -13.5% | 3 | 3/3 | 0 violations |
| `static:65536` | 71.3 ± 5.6 | 107.8 ± 3.2 | 132.3 ± 4.5 | 74.0 ± 5.0 | +29.3% | 3 | 3/3 | 0 violations |

- `static:8192` vs baseline (p99): ranges of the reps do not overlap

- `static:16384` vs baseline (p99): ranges of the reps do not overlap

- `static:65536` vs baseline (p99): ranges of the reps do not overlap

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![latency.png](latency.png)
![latency_timeline.png](latency_timeline.png)
