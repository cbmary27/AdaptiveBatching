# Spike test: skew-static-retry

Pipeline **skew**. Load: 75800 rec/s for 60 s, **182000 rec/s for 15 s** (the spike, t = 0), then 75800 rec/s for 90 s. 1 rep(s) per policy.
Settings: BatchSize=32768 MaxBatchSize=32768 EnablePendingBatchTimeout=true PendingBatchTimeoutInterval=200ms MinPendingBatchTimeout=10ms MaxPendingBatchTimeout=200ms EnableAdaptiveTimeoutController=false HOLO_AGG_WORK=300

| policy | runs ok | p50 before (ms) | p99 before (ms) | peak 1 s p99 (ms) | p99 spike+after (ms) | recovery (s) | peak achieved (rec/s) | delivered (%) | violations |
|---|---|---|---|---|---|---|---|---|---|
| static | 1/1 | 38 | 304 | 2904 | 2737 | 7 | 182006 | 99.9 | 0 |

- *before*: the last 30 s before the spike. *peak 1 s p99*: highest per-second p99 from the spike start to the end. *p99 spike+after*: p99 of every record from the spike start to the end.
- *recovery*: seconds after the spike ends until the per-second p99 stays at or below max(1.5 x p99 before, p99 before + 20 ms) for 5 s in a row; *never* = not within the run.
- *peak achieved*: the producer's real rate during the spike. If it is well below the target, the producer or Kafka was the limit, not the pipeline.
- *delivered*: sink records / (records sent x pipeline selectivity); about 100% means nothing was lost. *violations*: the taxi sink's own per-route count check.
