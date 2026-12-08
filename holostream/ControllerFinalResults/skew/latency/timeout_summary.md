# Experiment `skew-capacity`

- **Pipeline:** `skew` (Sensor readings, 80% from one hot device: parse x2, keyBy device, aggregate x3 (running stats, anomalies))
- **Baseline:** `static`; **policies:** `timeout`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** b3e46ee on timeout-final-experiments (+2 uncommitted changes)
- **Config overrides (all policies):** BatchSize=32768, MaxBatchSize=32768, EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms, MinPendingBatchTimeout=10ms, MaxPendingBatchTimeout=200ms, EnableAdaptiveTimeoutController=false
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 2: latency at a healthy rate

Constant input of **106200 records/s** = 70% of the baseline's mean capacity, 30 s warm-up, 120 s measured. Percentiles over every record of the measured window (2% histogram buckets).

| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |
|---|---|---|---|---|---|---|---|---|
| `static` | 35.3 ± 0.4 | 158.1 ± 0.0 | 221.3 ± 0.0 | 50.6 ± 0.2 |  | 3 | 3/3 | 0 violations |
| `timeout` | 36.5 ± 0.0 | 56.8 ± 0.7 | 73.0 ± 0.0 | 38.2 ± 0.1 | -67.0% | 3 | 3/3 | 0 violations |

- `timeout` vs baseline (p99): ranges of the reps do not overlap

**Workload setting:** `HOLO_AGG_WORK=300`.

**Policy clarification:** Static uses a fixed 200 ms timeout; the timeout policy enables the adaptive timeout controller.
