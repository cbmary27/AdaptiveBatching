# Experiment `join-rampdown`

- **Pipeline:** `join` (Two taxi projections joined by replay ID; rates count both inputs)
- **Baseline:** `static`; **policies:** `busy`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node1: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node2: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node3: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz; node4: Intel(R) Xeon(R) CPU E5-2450 0 @ 2.10GHz
- **Code:** a6d982a on low-rate-harness
- **Config overrides (all policies):** none
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | n/a |  | 0 |  |
| `busy` | n/a |  | 0 |  |

## Step 2: ramp-down from the healthy rate

One run per policy and rep: warm-up 60 s at 12500 rec/s, then 9 steps of 30 s from 12500 down to 1000 rec/s (no restart between steps). Each step is measured after its first 10 s: percentiles over every record (2% histogram buckets), mean ± sample std over the reps, % vs `static` in brackets.

### p50 latency (ms)

| rate (rec/s) | `static` | `busy` |
|---|---|---|
| 12500 | 365.7 ± 14.9 | 29.9 ± 0.0 (-91.8%) |
| 11100 | 418.1 ± 35.2 | 34.0 ± 0.4 (-91.9%) |
| 9600 | 483.8 ± 48.5 | 41.4 ± 10.3 (-91.5%) |
| 8200 | 514.4 ± 92.9 | 45.2 ± 9.5 (-91.2%) |
| 6800 | 464.1 ± 111.6 | 56.2 ± 8.5 (-87.9%) |
| 5300 | 818.1 ± 27.8 | 45.4 ± 0.0 (-94.5%) |
| 3900 | 891.1 ± 10.2 | 53.2 ± 1.1 (-94.0%) |
| 2400 | 885.3 ± 17.5 | 76.0 ± 0.0 (-91.4%) |
| 1000 | 867.9 ± 17.2 | 140.4 ± 2.8 (-83.8%) |

### p99 latency (ms)

| rate (rec/s) | `static` | `busy` |
|---|---|---|
| 12500 | 640.8 ± 124.1 | 46.6 ± 0.5 (-92.7%) |
| 11100 | 686.6 ± 68.4 | 51.2 ± 4.5 (-92.5%) |
| 9600 | 650.1 ± 45.4 | 62.1 ± 10.7 (-90.5%) |
| 8200 | 692.7 ± 89.0 | 68.5 ± 11.9 (-90.1%) |
| 6800 | 685.1 ± 142.4 | 81.0 ± 9.4 (-88.2%) |
| 5300 | 983.8 ± 11.3 | 83.3 ± 1.0 (-91.5%) |
| 3900 | 983.8 ± 11.3 | 106.4 ± 0.0 (-89.2%) |
| 2400 | 990.3 ± 11.3 | 158.1 ± 0.0 (-84.0%) |
| 1000 | 983.8 ± 11.3 | 292.5 ± 21.2 (-70.3%) |

### mean latency (ms)

| rate (rec/s) | `static` | `busy` |
|---|---|---|
| 12500 | 386.5 ± 34.5 | 31.2 ± 0.0 (-91.9%) |
| 11100 | 430.2 ± 22.7 | 34.1 ± 0.6 (-92.1%) |
| 9600 | 491.7 ± 52.8 | 41.3 ± 9.4 (-91.6%) |
| 8200 | 525.8 ± 93.9 | 45.8 ± 9.6 (-91.3%) |
| 6800 | 468.5 ± 109.6 | 55.9 ± 7.6 (-88.1%) |
| 5300 | 802.5 ± 31.9 | 46.5 ± 0.2 (-94.2%) |
| 3900 | 882.0 ± 13.8 | 56.0 ± 0.3 (-93.7%) |
| 2400 | 885.5 ± 8.5 | 80.3 ± 0.2 (-90.9%) |
| 1000 | 862.9 ± 21.3 | 151.6 ± 3.3 (-82.4%) |

### Throughput

Sink rate in rec/s (expected = rate x selectivity 0.483), and in how many reps the step kept up (sink ≥ 95% of expected, p50 not growing, median p50 ≤ 2000 ms).

| rate (rec/s) | expected | `static` | `busy` |
|---|---|---|---|
| 12500 | 6043 | 6060 (kept up 3/3) | 6059 (kept up 3/3) |
| 11100 | 5366 | 5417 (kept up 3/3) | 5380 (kept up 3/3) |
| 9600 | 4641 | 4615 (kept up 3/3) | 4658 (kept up 3/3) |
| 8200 | 3964 | 3988 (kept up 3/3) | 3917 (kept up 3/3) |
| 6800 | 3287 | 3307 (kept up 3/3) | 3303 (kept up 3/3) |
| 5300 | 2562 | 2520 (kept up 3/3) | 2572 (kept up 3/3) |
| 3900 | 1885 | 1890 (kept up 3/3) | 1891 (kept up 3/3) |
| 2400 | 1160 | 1156 (kept up 3/3) | 1167 (kept up 3/3) |
| 1000 | 483 | 485 (kept up 3/3) | 485 (kept up 3/3) |

- **Correctness (ramp-down runs):** 0 violations

Raw numbers: `capacity_runs.csv`, `rampdown_steps.csv`. Each run folder has its logs, `config.yaml`, `env.txt` and `result.json`.

## Figures

![capacity.png](capacity.png)
![rampdown_latency.png](rampdown_latency.png)
![rampdown_throughput.png](rampdown_throughput.png)
