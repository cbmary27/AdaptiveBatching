# Spike test: join-spike-24k-30s

Pipeline **join**. Load: 8700 rec/s for 60 s, **24000 rec/s for 30 s** (the spike, t = 0), then 8700 rec/s for 90 s. 3 rep(s) per policy.
Settings: defaults

| policy | runs ok | p50 before (ms) | p99 before (ms) | peak 1 s p99 (ms) | p99 spike+after (ms) | recovery (s) | peak achieved (rec/s) | delivered (%) | violations |
|---|---|---|---|---|---|---|---|---|---|
| static | 3/3 | 509 ± 27 | 722 ± 30 | 2742 ± 1694 | 2590 ± 1592 | 3 ± 3 | 23999 ± 0 | 99.9 ± 0.0 | 0 |
| busy | 3/3 | 34 ± 0 | 56 ± 0 | 4405 ± 632 | 4272 ± 700 | 6 ± 1 | 23999 ± 0 | 99.9 ± 0.1 | 0 |

- *before*: the last 30 s before the spike. *peak 1 s p99*: highest per-second p99 from the spike start to the end. *p99 spike+after*: p99 of every record from the spike start to the end.
- *recovery*: seconds after the spike ends until the per-second p99 stays at or below max(1.5 x p99 before, p99 before + 20 ms) for 5 s in a row; *never* = not within the run.
- *peak achieved*: the producer's real rate during the spike. If it is well below the target, the producer or Kafka was the limit, not the pipeline.
- *delivered*: sink records / (records sent x pipeline selectivity); about 100% means nothing was lost. *violations*: the taxi sink's own per-route count check.
