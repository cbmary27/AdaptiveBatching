# Final results (presented 2026-12-10)

These are the result tables behind every number and figure in our final
presentation. They were measured on CloudLab between 2026-12-08 and
2026-12-09:

- **Nodes:** node0 runs Kafka, the producer, source, sink and coordinator.
  Three worker nodes ran the other operators. All four nodes were Intel Xeon
  E5-2450.
- **Code:** commit `2e3ad1c` on `experiment-harness`.
- **Config:** `MaxBatchSize=131072`, and the static baseline is 32 KB with a
  200 ms timeout.
- **Repetitions and correctness:** 3 runs per policy in every experiment, and
  0 correctness violations in every run.

## What is here

| Folder | Experiment | Used for |
|---|---|---|
| `experiments/final-taxi3/` | taxi: capacity, then latency at 89.1k rec/s | figures 2, 4 (taxi), 5 |
| `experiments/final-skew/` | skewed keyBy: capacity, then latency at 96.5k rec/s | figures 1, 2, 4 (skew) |
| `experiments/final-join/` | join: capacity, then latency at 13.7k rec/s | figures 2, 4 (join) |
| `experiments/final-taxi-busy32k/` | check: busy on taxi with `MaxBatchSize=32768` (its p99 stays high, so the 128 KB cap is not the cause) | text only |
| `low_rate_experiments/final-rampdown-taxi/`, `final-rampdown-skew/` | low load: rate stepped down from 70% of capacity to 10k rec/s | figure 3 |
| `spike/final-spike3/` | spike: taxi 10k -> 130k rec/s for 15 s -> 10k, with routeStats parallelism 1 | figure 6 |

Each experiment folder has a `summary.md` with readable tables, the per-run
CSVs (`capacity_runs.csv`, `latency_runs.csv`, `rampdown_steps.csv`,
`timeline.csv`) and the exact settings (`experiment.json`, `spike.json`).
`runs/` keeps every run's `result.json` and per-second `sink.csv`. The full
worker logs were too large to commit.

## Rebuilding the figures (no CloudLab needed)

From `holostream/`, with Python 3 and matplotlib (`pip install matplotlib` or `sudo apt install python3-matplotlib`):

```bash
bash scripts/figures/make_figures.sh                 # reads results/final/, writes figures/
```

| Figure | Script |
|---|---|
| `1_headline_skew`, `2_latency_*`, `3_lowload_*`, `4_pipeline_*` | `scripts/figures/final_figures.py` |
| `5_appendix_busy_taxi` | `scripts/figures/busy_timeline.py` |
| `6_spike_taxi`, `6_spike_taxi_p50` | `scripts/figures/spike_figure.py` (input from `spike_per_rep.py`) |
| `0_appendix_method`, `0_appendix_pipelines` | `scripts/figures/appendix.py`, `pipelines.py` (text and diagrams, no data) |

## Rerunning the experiments

Set up CloudLab as in the [top-level README](../../../README.md#quick-start-one-run-of-each-pipeline-on-cloudlab)
(steps 1-3). Then run these on node0 from `holostream/`, inside `tmux`. Ours
used worker nodes `node2 node3 node4`, because node1 failed the link test;
use any three healthy nodes.

```bash
NODES="node1 node2 node3"

# Capacity + latency at 70% of static capacity, 3 reps (about 2-3 h each)
python3 scripts/experiments/bench.py run --pipeline taxi --policy batchadapt,busy,timeout \
    --nodes "$NODES" --set MaxBatchSize=131072 --warmup-secs 60 --name final-taxi3
python3 scripts/experiments/bench.py run --pipeline skew --policy batchadapt,busy,timeout \
    --nodes "$NODES" --set MaxBatchSize=131072 --warmup-secs 60 --name final-skew
python3 scripts/experiments/bench.py run --pipeline join --policy batchadapt,busy,timeout \
    --nodes "$NODES" --set MaxBatchSize=131072 --warmup-secs 60 --name final-join

# Low load: from 70% of static capacity down to 10k rec/s in 9 steps (about 1.5 h each)
python3 scripts/low_rate_experiments/rampdown.py run --pipeline taxi --policy batchadapt,busy,timeout \
    --nodes "$NODES" --set MaxBatchSize=131072 --rate 89100 --reps 3 --name final-rampdown-taxi
python3 scripts/low_rate_experiments/rampdown.py run --pipeline skew --policy batchadapt,busy,timeout \
    --nodes "$NODES" --set MaxBatchSize=131072 --rate 96500 --reps 3 --name final-rampdown-skew

# Spike: 10k -> 130k for 15 s -> 10k; routeStats=1 so that 130k is above capacity (about 1 h)
python3 scripts/spike/spike.py run --name final-spike3 --pipeline taxi \
    --policies static,batchadapt,busy,timeout --rate 10000 --peak 130000 \
    --nodes "$NODES" --set MaxBatchSize=131072 --par routeStats=1
python3 scripts/figures/spike_per_rep.py results/spike/final-spike3
```

How our runs differed from these commands:

- **Staged runs:** we ran the capacity stage and the latency stage separately
  (`bench.py capacity`, then `bench.py latency --exp ...`), and skew and join
  started with `--reps 2` and got their third rep later. `bench.py run --reps 3`
  (the default) does the same in one go.
- **Rates:** the `--rate` values are 70% of our static capacity. On other
  hardware, take them from the `latency_rate` line of your own `bench.py run`
  results.

To make figures from your own runs, copy them into one folder with the same
layout (`experiments/`, `low_rate_experiments/`, `spike/`), then run
`bash scripts/figures/make_figures.sh <that folder> <output folder>`. The figure
titles and notes quote our numbers, so check them against your data.

Results go to `results/experiments/<name>/`, `results/low_rate_experiments/<name>/`
and `results/spike/<name>/`. Each has a `summary.md`. If a run fails, see
"If a run fails" in the top-level README.
