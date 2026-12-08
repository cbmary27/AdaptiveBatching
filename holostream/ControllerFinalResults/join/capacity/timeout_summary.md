# Experiment `join-capacity`

- **Pipeline:** `join` (Two taxi projections joined by replay ID; rates count both inputs)
- **Baseline:** `static`; **policies:** `timeout`
- **Setup:** node0 + node1 node2 node3 node4, local: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node1: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node2: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node3: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz; node4: Intel(R) Xeon(R) CPU E5530 @ 2.40GHz
- **Code:** f22899c on timeout-final-experiments (+5 uncommitted changes)
- **Config overrides (all policies):** BatchSize=32768, MaxBatchSize=32768, EnablePendingBatchTimeout=true, PendingBatchTimeoutInterval=200ms, MinPendingBatchTimeout=10ms, MaxPendingBatchTimeout=200ms, EnableAdaptiveTimeoutController=false
- **Reps:** 3 per policy and stage; values are mean ± sample std over the reps

## Step 1: maximum sustainable capacity

Highest input rate (records/s) at which the sink kept up (≥ 95% of the expected rate, p50 not growing, median p50 ≤ 2000 ms), from a fine ramp after a coarse search.

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | 19800 ± 1230 |  | 3 | 19090, 21220, 19090 |
| `timeout` | 20113 ± 941 (lower bound) | +1.6% | 3 | 19570, 21200, 19570 |

- `timeout` vs baseline: ranges of the reps **overlap**, so no clear difference

### Additional capacity test

The adaptive timeout extension sustained 21,200 records/s but failed the sustainability criteria at 23,000 records/s. This exploratory run is not included in the original three-repetition mean.

**Policy clarification:** Static uses a fixed 200 ms timeout; the timeout policy enables the adaptive timeout controller.
