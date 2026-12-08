# Experiment `join-rampdown`

- **Pipeline:** `join` (Two taxi projections joined by replay ID; rates count both inputs)
- **Baseline:** `static`; **policies:** `timeout`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** b3e46ee on timeout-final-experiments (+2 uncommitted changes)
- **Config overrides (all policies):** BatchSize=32768, MaxBatchSize=32768, EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms, MinPendingBatchTimeout=10ms, MaxPendingBatchTimeout=200ms, EnableAdaptiveTimeoutController=false
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | n/a |  | 0 |  |
| `timeout` | n/a |  | 0 |  |

## Step 2: ramp-down from the healthy rate

One run per policy and rep: warm-up 60 s at 13900 rec/s, then 9 steps of 30 s from 13900 down to 1000 rec/s (no restart between steps). Each step is measured after its first 10 s: percentiles over every record (2% histogram buckets), mean ± sample std over the reps, % vs `static` in brackets.

### p50 latency (ms)

| rate (rec/s) | `static` | `timeout` |
|---|---|---|
| 13900 | 385.3 ± 0.0 | 154.9 ± 0.0 (-59.8%) |
| 12300 | 425.4 ± 0.0 | 167.7 ± 0.0 (-60.6%) |
| 10700 | 469.8 ± 9.3 | 185.2 ± 0.0 (-60.6%) |
| 9100 | 495.2 ± 5.6 | 209.9 ± 2.4 (-57.6%) |
| 7400 | 588.0 ± 13.4 | 244.3 ± 0.0 (-58.4%) |
| 5800 | 716.6 ± 8.2 | 286.3 ± 0.0 (-60.1%) |
| 4200 | 891.1 ± 10.2 | 314.2 ± 14.2 (-64.7%) |
| 2600 | 902.9 ± 0.0 | 390.5 ± 9.0 (-56.7%) |
| 1000 | 902.9 ± 0.0 | 688.8 ± 7.9 (-23.7%) |

### p99 latency (ms)

| rate (rec/s) | `static` | `timeout` |
|---|---|---|
| 13900 | 576.4 ± 6.6 | 204.5 ± 0.0 (-64.5%) |
| 12300 | 615.7 ± 7.0 | 221.3 ± 0.0 (-64.1%) |
| 10700 | 716.6 ± 8.2 | 246.0 ± 2.8 (-65.7%) |
| 9100 | 721.4 ± 8.2 | 275.2 ± 5.5 (-61.8%) |
| 7400 | 780.9 ± 8.9 | 312.0 ± 3.6 (-60.0%) |
| 5800 | 897.0 ± 10.2 | 365.5 ± 4.2 (-59.2%) |
| 4200 | 1044.0 ± 12.0 | 434.1 ± 17.2 (-58.4%) |
| 2600 | 1030.3 ± 11.7 | 546.9 ± 16.5 (-46.9%) |
| 1000 | 1016.8 ± 0.0 | 885.1 ± 0.0 (-12.9%) |

### mean latency (ms)

| rate (rec/s) | `static` | `timeout` |
|---|---|---|
| 13900 | 388.8 ± 2.1 | 152.6 ± 0.1 (-60.7%) |
| 12300 | 424.2 ± 0.6 | 167.0 ± 0.8 (-60.6%) |
| 10700 | 475.7 ± 6.1 | 183.8 ± 0.4 (-61.4%) |
| 9100 | 497.8 ± 5.5 | 208.2 ± 0.8 (-58.2%) |
| 7400 | 584.6 ± 9.0 | 239.4 ± 0.2 (-59.0%) |
| 5800 | 710.1 ± 3.8 | 281.0 ± 0.6 (-60.4%) |
| 4200 | 878.4 ± 2.8 | 308.3 ± 8.3 (-64.9%) |
| 2600 | 897.7 ± 8.4 | 388.3 ± 8.7 (-56.7%) |
| 1000 | 906.0 ± 0.3 | 689.3 ± 5.0 (-23.9%) |

### Throughput

Sink rate in rec/s (expected = rate x selectivity 0.483), and in how many reps the step kept up (sink ≥ 95% of expected, p50 not growing, median p50 ≤ 2000 ms).

| rate (rec/s) | expected | `static` | `timeout` |
|---|---|---|---|
| 13900 | 6720 | 6727 (kept up 3/3) | 6824 (kept up 3/3) |
| 12300 | 5946 | 5965 (kept up 3/3) | 6042 (kept up 3/3) |
| 10700 | 5173 | 5268 (kept up 3/3) | 5100 (kept up 3/3) |
| 9100 | 4399 | 4368 (kept up 3/3) | 4416 (kept up 3/3) |
| 7400 | 3577 | 3649 (kept up 3/3) | 3569 (kept up 3/3) |
| 5800 | 2804 | 2796 (kept up 3/3) | 2747 (kept up 3/3) |
| 4200 | 2030 | 2046 (kept up 3/3) | 2047 (kept up 3/3) |
| 2600 | 1257 | 1278 (kept up 3/3) | 1255 (kept up 3/3) |
| 1000 | 483 | 470 (kept up 3/3) | 481 (kept up 3/3) |

- **Correctness (ramp-down runs):** 0 violations

Raw numbers: `capacity_runs.csv`, `rampdown_steps.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![rampdown_latency.png](rampdown_latency.png)
![rampdown_throughput.png](rampdown_throughput.png)
