# Experiment `join-capacity`

- **Pipeline:** `join` (Two taxi projections joined by replay ID; rates count both inputs)
- **Baseline:** `static`; **policies:** `timeout`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** f22899c on timeout-final-experiments (+5 uncommitted changes)
- **Config overrides (all policies):** BatchSize=32768, MaxBatchSize=32768, EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms, MinPendingBatchTimeout=10ms, MaxPendingBatchTimeout=200ms, EnableAdaptiveTimeoutController=false
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 2: latency at a healthy rate

Constant input of **13900 records/s** = 70% of the baseline's mean capacity, 30 s warm-up, 120 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static` | 382.8 ± 8.8 | 522.0 ± 6.0 | 631.0 ± 75.9 | 390.2 ± 5.3 |  | 3 | 3/3 | 0 violations |
| `timeout` | 143.2 ± 5.0 | 184.2 ± 10.7 | 258.2 ± 110.1 | 142.7 ± 7.7 | -59.1% | 3 | 3/3 | 0 violations |

- `timeout` vs baseline (p99): ranges of the reps do not overlap

**Policy clarification:** Static uses a fixed 200 ms timeout; the timeout policy enables the adaptive timeout controller.
