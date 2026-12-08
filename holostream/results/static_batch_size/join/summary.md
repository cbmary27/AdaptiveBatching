# Experiment `join`

- **Pipeline:** `join` (Two taxi projections joined by replay ID; rates count both inputs)
- **Baseline:** `static:32768`; **policies:** `static:8192`, `static:16384`, `static:65536`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** b3e46ee on timeout-final-experiments (+2 uncommitted changes)
- **Config overrides (all policies):** EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms, EnableAdaptiveTimeoutController=false
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static:32768` | 22230 ± 0 |  | 3 | 22230, 22230, 22230 |
| `static:8192` | 18367 ± 1536 | -17.4% | 3 | 17480, 20140, 17480 |
| `static:16384` | 6800 ± 0 (lower bound) | -69.4% | 3 | 6800, 6800, 6800 |
| `static:65536` | 18367 ± 3072 | -17.4% | 3 | 14820, 20140, 20140 |

- `static:8192` vs baseline: ranges of the reps do not overlap

- `static:16384` vs baseline: ranges of the reps do not overlap

- `static:65536` vs baseline: ranges of the reps do not overlap

## Step 2: latency at a healthy rate

Constant input of **15600 records/s** = 70% of the baseline's mean capacity, 20 s warm-up, 60 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static:32768` | 335.4 ± 0.0 | 472.8 ± 5.4 | 543.1 ± 6.2 | 342.5 ± 1.2 |  | 3 | 3/3 | 0 violations |
| `static:8192` | 102.2 ± 0.0 | 174.5 ± 0.0 | 200.4 ± 0.0 | 109.1 ± 0.1 | -63.1% | 3 | 3/3 | 0 violations |
| `static:16384` | 187.7 ± 4.3 | 292.5 ± 19.7 | 331.9 ± 29.5 | 196.4 ± 0.2 | -38.9% | 3 | 3/3 | 0 violations |
| `static:65536` | 550.3 ± 0.0 | 716.6 ± 8.2 | 791.2 ± 9.1 | 551.3 ± 3.6 | +45.7% | 3 | 3/3 | 0 violations |

- `static:8192` vs baseline (p99): ranges of the reps do not overlap

- `static:16384` vs baseline (p99): ranges of the reps do not overlap

- `static:65536` vs baseline (p99): ranges of the reps do not overlap

Raw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![latency.png](latency.png)
![latency_timeline.png](latency_timeline.png)
