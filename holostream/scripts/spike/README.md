# Spike test

A steady load, a short burst (the spike), then the steady load again. It runs once per policy and rep, and shows how each policy reacts and how fast latency comes back after the burst.

It **only adds files** (this folder) and changes nothing in `scripts/experiments/`. Each run is a normal `bench.py once` call, so the build, nodes, placement, priming and logs are the same as in the harness. The analysis reuses `analyze.py`'s readers. Results go to `results/spike/`, separate from `results/experiments/`.

```
rate ─────────┐    ┌──────────────────── rate
              │peak│
   --before   │    │       --after
   (60 s)     │15 s│       (90 s)
              t = 0 (spike start)
```

## Run it

On node0 of the 5-node CloudLab experiment (same setup as `bench.py run`):

```bash
cd ~/Fall26-Team-8/holostream
python3 scripts/spike/spike.py run --name taxi-spike \
    --rate 60000 --peak 130000 \
    --policies static,batchrate,busy \
    --set MaxBatchSize=131072 \
    --nodes "node1 node2 node3 node4"
```

**Skew.** With `--env HOLO_AGG_WORK=300` the static capacity was ~152k on CloudLab,
and the producer reached 160k, so `--rate 64000 --peak 160000` overloads both
policies during the spike. Without the knob the hot aggregate never gets busy enough
for busy to treat it differently from the cold channels.

    python3 scripts/spike/spike.py run --pipeline skew --policies static,busy \
        --name skew-spike --rate 64000 --peak 160000 \
        --env HOLO_AGG_WORK=300 --set MinBatchSize=8192 \
        --nodes "node1 node2 node3 node4"

- That's 3 policies × 3 reps × about 3.5 min each, so roughly 35 to 40 minutes.
- Running it again with the same `--name` resumes it and skips the runs that already finished. Failed runs are rerun.
- `--before / --spike / --after` (s) change the shape, and `--reps` the repetitions. `--set / --env / --par` are passed to every run, as in bench.py.
- For a quick local check: `--rate 5000 --peak 20000 --before 20 --spike 10 --after 30 --reps 1`.

**Picking the rates.** `--rate` should be a comfortable load (about 50% of capacity). `--peak` should be at or above the capacity of the static baseline, so a backlog builds up during the spike. On CloudLab taxi the static capacity was about 133k rec/s, and the producer itself tops out around 138k. So a peak above about 135k isn't possible, and the table's *peak achieved* column tells you if the producer fell short. If you need a spike well above capacity, lower the pipeline's capacity instead, for example with `--par routeStats=1`.

## What you get

`results/spike/<name>/`:

| File | What |
|---|---|
| `summary.md` | per policy, mean ± std over reps: p50/p99 in the 30 s before the spike, highest 1 s p99, p99 from the spike to the end, **recovery time**, the producer's real rate during the spike, delivery % and the taxi correctness check |
| `timeline.csv` | per policy and second (reps merged): records, p50, p99 |
| `spike.png` | latency (p50 dashed, p99 solid) and sink throughput over time with the spike shaded, plus batch sizes over time for rep 1 of each adaptive policy |
| `runs/<policy>-rep<k>/` | the bench.py `once` experiment of each run (all logs) |

**Recovery time** counts the seconds after the spike ends until the per-second p99 stays at or below max(1.5 × p99 before, p99 before + 20 ms) for 5 s in a row. *never* means it didn't recover before the run ended (make `--after` longer).

Rewrite the report later with `python3 scripts/spike/spike.py report results/spike/<name>`.
