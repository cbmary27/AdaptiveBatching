# Spike test: final-spike3

Pipeline **taxi**. Load: 10000 rec/s for 60 s, **130000 rec/s for 15 s** (the spike, t = 0), then 10000 rec/s for 90 s. 3 rep(s) per policy.
Settings: MaxBatchSize=131072 --par routeStats=1

| policy | runs ok | p50 before (ms) | p99 before (ms) | peak 1 s p99 (ms) | p99 spike+after (ms) | recovery (s) | peak achieved (rec/s) | delivered (%) | violations |
|---|---|---|---|---|---|---|---|---|---|
| static | 3/3 | 133 ± 2 | 207 ± 2 | 2449 ± 147 | 2385 ± 142 | 4 ± 0 | 130000 ± 4 | 99.9 ± 0.1 | 0 |
| batchadapt | 3/3 | 26 ± 0 | 38 ± 0 | 1080 ± 57 | 1059 ± 56 | 6 ± 0 | 130002 ± 5 | 99.9 ± 0.0 | 0 |
| busy | 3/3 | 19 ± 1 | 38 ± 1 | 11122 ± 8589 | 11122 ± 8589 | 22 ± 3 | 130001 ± 7 | 99.9 ± 0.0 | 0 |
| timeout | 3/3 | 67 ± 0 | 82 ± 1 | 2231 ± 313 | 2175 ± 328 | 3 ± 0 | 130000 ± 3 | 99.9 ± 0.0 | 0 |

- *before*: the last 30 s before the spike. *peak 1 s p99*: highest per-second p99 from the spike start to the end. *p99 spike+after*: p99 of every record from the spike start to the end.
- *recovery*: seconds after the spike ends until the per-second p99 stays at or below max(1.5 x p99 before, p99 before + 20 ms) for 5 s in a row; *never* = not within the run.
- *peak achieved*: the producer's real rate during the spike. If it is well below the target, the producer or Kafka was the limit, not the pipeline.
- *delivered*: sink records / (records sent x pipeline selectivity); about 100% means nothing was lost. *violations*: the taxi sink's own per-route count check.
