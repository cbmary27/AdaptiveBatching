# Spike test: join-spike

Pipeline **join**. Load: 9900 rec/s for 60 s, **23800 rec/s for 15 s** (the spike, t = 0), then 9900 rec/s for 90 s. 3 rep(s) per policy.
Settings: BatchSize=32768 MaxBatchSize=32768 EnablePendingBatchTimeout=true PendingBatchTimeoutInterval=200ms MinPendingBatchTimeout=10ms MaxPendingBatchTimeout=200ms EnableAdaptiveTimeoutController=false

| policy | runs ok | p50 before (ms) | p99 before (ms) | peak 1 s p99 (ms) | p99 spike+after (ms) | recovery (s) | peak achieved (rec/s) | delivered (%) | violations |
|---|---|---|---|---|---|---|---|---|---|
| static | 3/3 | 434 ± 0 | 707 ± 8 | 807 ± 18 | 698 ± 0 | 1 ± 1 | 23798 ± 0 | 99.8 ± 0.1 | 0 |
| timeout | 3/3 | 172 ± 2 | 233 ± 3 | 273 ± 3 | 253 ± 3 | 2 ± 1 | 23798 ± 1 | 99.8 ± 0.2 | 0 |

- *before*: the last 30 s before the spike. *peak 1 s p99*: highest per-second p99 from the spike start to the end. *p99 spike+after*: p99 of every record from the spike start to the end.
- *recovery*: seconds after the spike ends until the per-second p99 stays at or below max(1.5 x p99 before, p99 before + 20 ms) for 5 s in a row; *never* = not within the run.
- *peak achieved*: the producer's real rate during the spike. If it is well below the target, the producer or Kafka was the limit, not the pipeline.
- *delivered*: sink records / (records sent x pipeline selectivity); about 100% means nothing was lost. *violations*: the taxi sink's own per-route count check.


Results combine three successful runs per policy, including retries. Original failed attempts and run provenance are recorded in run_history.json.

### Repetition note

The summary combines three successful repetitions per policy, including retries of failed runs.

**Policy clarification:** Static uses a fixed 200 ms timeout; the timeout policy enables the adaptive timeout controller.
