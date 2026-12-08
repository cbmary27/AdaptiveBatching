# Experiment `skew`

- **Pipeline:** `skew` (Sensor readings, 80% from one hot device: parse x2, keyBy device, aggregate x3 (running stats, anomalies))
- **Baseline:** `static:32768`; **policies:** `static:8192`, `static:16384`, `static:65536`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** b3e46ee on timeout-final-experiments (+2 uncommitted changes)
- **Config overrides (all policies):** EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms, EnableAdaptiveTimeoutController=false
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static:32768` | 150960 ± 0 |  | 3 | 150960, 150960, 150960 |
| `static:8192` | 137660 ± 11518 | -8.8% | 3 | 150960, 131010, 131010 |
| `static:16384` | 13250 ± 3031 (lower bound) | -91.2% | 3 | 15000, 15000, 9750 |
| `static:65536` | 150960 ± 0 | +0.0% | 3 | 150960, 150960, 150960 |

- `static:8192` vs baseline: ranges of the reps **overlap**, so no clear difference

- `static:16384` vs baseline: ranges of the reps do not overlap

- `static:65536` vs baseline: ranges of the reps **overlap**, so no clear difference

## Step 2: latency at a healthy rate

Constant input of **105700 records/s** = 70% of the baseline's mean capacity, 20 s warm-up, 60 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static:32768` | 35.1 ± 0.0 | 158.1 ± 0.0 | 221.3 ± 0.0 | 50.4 ± 0.4 |  | 3 | 3/3 | 0 violations |
| `static:8192` | 21.7 ± 0.2 | 55.0 ± 1.7 | 72.1 ± 4.3 | 26.7 ± 0.7 | -67.4% | 3 | 3/3 | 0 violations |
| `static:16384` | 26.6 ± 0.0 | 87.8 ± 1.0 | 122.2 ± 0.0 | 35.0 ± 0.4 | -44.8% | 3 | 3/3 | 0 violations |
| `static:65536` | 54.2 ± 0.0 | 249.2 ± 0.0 | 342.3 ± 11.9 | 76.0 ± 0.3 | +54.7% | 3 | 3/3 | 0 violations |

- `static:8192` vs baseline (p99): ranges of the reps do not overlap

- `static:16384` vs baseline (p99): ranges of the reps do not overlap

- `static:65536` vs baseline (p99): ranges of the reps do not overlap

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![latency.png](latency.png)
![latency_timeline.png](latency_timeline.png)
