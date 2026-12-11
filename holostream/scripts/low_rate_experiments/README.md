# Ramp down experiment

How do the batch size policies behave when the load goes **down**? One run
per policy starts at the healthy rate and steps the rate down to a low rate,
without restarting the job, so each controller has to adapt as the load falls.
Every policy runs next to static batching, on the same machines, with the same
code and config, as in the experiment harness.

```bash
python3 scripts/low_rate_experiments/rampdown.py run --pipeline taxi --policy busy \
    --nodes "node1 node2 node3 node4" --name taxi-rampdown --capacity-max 180000
```
If the capacity is already known for the pipeline, the following command can be used instead specifying the capacity:

```bash
python3 scripts/low_rate_experiments/rampdown.py run --pipeline taxi --policy busy \
    --nodes "node1 node2 node3 node4" --name taxi-rampdown --rate 86600
```

*Replace 86600 with achieved capacity.

`rampdown.py` imports the experiment harness (`scripts/experiments/bench.py` and
`analyze.py`) and uses it unchanged: experiment folder, build, runs
(`run_once.sh`), pipelines, policies, the capacity stage, judging and
percentiles. Read `scripts/experiments/README.md` for the setup (Kafka,
CloudLab nodes, ssh) and for how policies and pipelines are defined.

## What it measures

1. **Capacity:** the harness's capacity stage, unchanged: a coarse ramp, then a fine
   ramp `--reps` times per policy, policies interleaved.
2. **Ramp-down:** start rate = `--healthy` (0.7) x static's mean capacity, the
   same rule as the harness's latency stage. Then, `--reps` times per policy
   (interleaved: static, then the listed policies), **one run**:

   ```
   warm-up at the start rate --rd-warmup-secs (60 s, not measured)
   -> start rate -> ... evenly spaced ... -> --to-rate       (--steps steps, --rd-step-secs each)
   e.g. 86.6k (60 s) -> 86.6k, 77.0k, 67.4k, 57.9k, 48.3k, 38.7k, 29.2k, 19.6k, 10.0k
   ```

   All steps always run (no early stop). Each step is measured after its first
   `--rd-settle-secs` (10 s):
   - **latency:** p50, p95, p99, mean of every record that reached the sink
     (2% histogram buckets),
   - **throughput:** sink rate vs expected (rate x the pipeline's selectivity),
     and whether the step kept up (sink ≥ 95% of expected, p50 not growing,
     median p50 ≤ 2000 ms, the same rules as the harness).

## Options

| Option | Default | Meaning |
|---|---|---|
| `--pipeline`, `--policy`, `--baseline`, `--nodes`, `--set`, `--env`, `--par`, `--reps` | | the same as in `bench.py` |
| `--policy` | | any `scripts/experiments/policies/<name>.env` or `static:<bytes>`; several: `busy,threshold,batchtarget` |
| `--capacity-max` etc. | pipeline file | capacity stage options, the same as in `bench.py` |
| `--healthy` | 0.7 | start rate = this x static's mean capacity |
| `--rate` | | start at this rate instead and **skip the capacity stage** |
| `--to-rate` | 10000 | last (lowest) rate |
| `--steps` | 9 | steps from the start rate down to `--to-rate`, evenly spaced |
| `--rates` | | explicit step rates instead, e.g. `86600,60000,40000,20000,10000` |
| `--rd-step-secs` | 30 | seconds per step |
| `--rd-warmup-secs` | 60 | warm-up at the start rate, not measured (the busy controller waits 25 s before its first decision, then needs ~16 s to settle) |
| `--rd-settle-secs` | 10 | first seconds of each step not measured (time for the controllers to react) |

Resume a stopped experiment with `--exp results/low_rate_experiments/<name>`
(finished runs are kept; add `--retry-failed` to redo failed ones). Rewrite the
report with `rampdown.py report results/low_rate_experiments/<name>`.

## Output

Everything goes to `results/low_rate_experiments/<name>/` (the harness's experiments stay
in `results/experiments/`):

- `summary.md`: the harness's header and capacity table, then the ramp-down tables:
  p50, p99 and mean latency per step (rows) and policy (columns), mean ± std
  over the reps, % vs static; and throughput per step (sink rate, kept up x/reps)
- `rampdown_steps.csv`: one row per run and step (all numbers)
- `capacity_runs.csv`, and with matplotlib: `capacity.png`,
  `rampdown_latency.png` (p50 and p99 vs rate, log scale),
  `rampdown_throughput.png` (sink rate vs expected)
- `runs/capacity-*/...` and `runs/rampdown/<policy>/rep<n>/`: every run's
  logs, `config.yaml`, `env.txt`, `result.json`

## Time

Capacity: ~6.5 min per coarse run and ~4.3 min per fine run, for static and
every policy. Ramp-down: warm-up + steps x step length + ~1 min overhead per
run (60 + 9 x 30 s → ~6.5 min). With one policy (static + busy, 3 reps):
~37 min capacity + ~40 min ramp-down ≈ **1 h 20 min**. Each extra policy adds
~20 min to each stage.
