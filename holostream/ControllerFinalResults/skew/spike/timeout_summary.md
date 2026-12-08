# Spike test: skew-spike

Pipeline **skew**. Load: 75800 rec/s for 60 s, **182000 rec/s for 15 s** (the spike, t = 0), then 75800 rec/s for 90 s. 3 rep(s) per policy.
Settings: BatchSize=32768 MaxBatchSize=32768 EnablePendingBatchTimeout=true PendingBatchTimeoutInterval=200ms MinPendingBatchTimeout=10ms MaxPendingBatchTimeout=200ms EnableAdaptiveTimeoutController=false HOLO_AGG_WORK=300

| policy | runs ok | p50 before (ms) | p99 before (ms) | peak 1 s p99 (ms) | p99 spike+after (ms) | recovery (s) | peak achieved (rec/s) | delivered (%) | violations |
|---|---|---|---|---|---|---|---|---|---|
| static | 3/3 | 38 ± 0 | 306 ± 4 | 2740 ± 163 | 2615 ± 130 | 6 ± 1 | 182004 ± 11 | 99.8 ± 0.0 | 0 |
| timeout | 3/3 | 37 ± 0 | 62 ± 1 | 3095 ± 574 | 2999 ± 593 | 7 ± 2 | 182003 ± 3 | 99.8 ± 0.1 | 0 |

- *before*: the last 30 s before the spike. *peak 1 s p99*: highest per-second p99 from the spike start to the end. *p99 spike+after*: p99 of every record from the spike start to the end.
- *recovery*: seconds after the spike ends until the per-second p99 stays at or below max(1.5 x p99 before, p99 before + 20 ms) for 5 s in a row; *never* = not within the run.
- *peak achieved*: the producer's real rate during the spike. If it is well below the target, the producer or Kafka was the limit, not the pipeline.
- *delivered*: sink records / (records sent x pipeline selectivity); about 100% means nothing was lost. *violations*: the taxi sink's own per-route count check.


Results combine three successful runs per policy, including retries. Original failed attempts and run provenance are recorded in run_history.json.

### Repetition note

The summary combines three successful repetitions per policy, including retries of failed runs.

**Workload setting:** `HOLO_AGG_WORK=300`.

**Policy clarification:** Static uses a fixed 200 ms timeout; the timeout policy enables the adaptive timeout controller.
