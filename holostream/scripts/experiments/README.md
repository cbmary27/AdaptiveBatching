# Running experiments (Team 8 benchmark harness)

One command compares a **batch size policy** with **static batching** on one
of our benchmark pipelines, on your laptop or on CloudLab, and writes a
summary table and figures:

```bash
python3 scripts/experiments/bench.py run --pipeline taxi --policy batchadapt
```

Everything an experiment needs (code version, config, hardware, every run's
logs) ends up in one folder, `results/experiments/<name>/`, so anyone can
check or repeat it.

- [What an experiment measures](#what-an-experiment-measures)
- [Setup](#setup)
- [Quick start](#quick-start)
- [Running on CloudLab](#running-on-cloudlab)
- [What you get](#what-you-get)
- [Options](#options)
- [Adding a pipeline or a policy](#adding-a-pipeline-or-a-policy)
- [How it works](#how-it-works)
- [Troubleshooting](#troubleshooting)

## What an experiment measures

An experiment answers two questions about **one** policy on **one** pipeline,
always next to the static baseline:

1. **Capacity:** what is the highest input rate the pipeline keeps up with?
   Does the policy raise it?
2. **Latency at a healthy load:** at 70% of the baseline's capacity (busy but
   not overloaded), does the policy lower the end-to-end latency?

```mermaid
flowchart TD
    A["bench.py run --pipeline P --policy X"] --> B["build once, copy binaries into the experiment folder"]
    B --> C["Step 1: capacity<br/>coarse ramp per policy (x1.3 per step)<br/>then fine ramp x3 reps per policy"]
    C --> D["healthy rate = 0.7 x static capacity<br/>(the same input for every policy)"]
    D --> E["Step 2: latency<br/>constant healthy rate, x3 reps per policy"]
    E --> F["summary.md, CSVs, figures"]
```

Rules the harness enforces, so the comparison is fair:

| Rule | How |
|---|---|
| **The baseline is always static batching** | Every experiment runs `static` (the `BatchSize` of `config.yaml`, or `--baseline static:<bytes>`) next to the policy. A static run fails if a controller's log line shows up in it. |
| **One variable** | Policy and baseline use the same binaries, `config.yaml`, parallelism, placement, rates and durations. The only difference is the policy's own `HOLO_*` variables. Config changes (`--set`) apply to every policy. |
| **Baselines are rerun for every case** | Every experiment measures its own baseline; nothing is reused from other experiments. Resuming an experiment on other hardware (other CPU, core count, memory or number of nodes) is refused. |
| **≥ 3 repetitions, averaged** | `--reps 3` by default for the capacity fine ramp and the latency runs; reports show mean ± sample standard deviation and every single value. Policies run interleaved (static, X, static, X, …), so slow drift on a machine hits both. |
| **The policy really ran** | Each policy file names a log line (`REQUIRES_LOG`) its controller prints when it starts. If it is missing (e.g. you are on a branch without that controller), the run fails instead of silently measuring static batching. |
| **No hidden producer limit** | The producer logs the rate it really reached. A step where it fell short is marked *invalid*, not *failed*. |

## Setup

You need Go (the harness builds the binaries itself with `go build`), Python 3 (standard
library only; `pip install matplotlib` for the figures), and Kafka running on
`localhost:9092` on the machine you start from (node0 on CloudLab).

```bash
# Kafka 3.9 (once per machine)
cd ~ && curl -LO https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz && tar xzf kafka_2.13-3.9.0.tgz
cd ~/kafka_2.13-3.9.0
bin/kafka-storage.sh format -t "$(bin/kafka-storage.sh random-uuid)" -c config/kraft/server.properties
bin/kafka-server-start.sh -daemon config/kraft/server.properties   # again after every reboot
nc -z localhost 9092 && echo "Kafka up"
```

The harness finds `kafka-topics.sh` on the `PATH` or in `~/kafka_2.13-3.9.0/bin/`
(else set `KAFKA_TOPICS=/path/to/kafka-topics.sh`). Every run uses a fresh
topic and deletes it at the end.

**Policies.** `bench.py list` shows every policy. The four we present are
`static` (baseline), `batchadapt`, `busy` and `timeout`; `batchrate*`,
`batchtarget` and `threshold` are earlier controllers kept for comparison.

## Quick start

From the repo root:

```bash
python3 scripts/experiments/bench.py list          # pipelines and policies

# One exploratory run with your own load phases (not a result, just a look)
python3 scripts/experiments/bench.py once --pipeline keyby --policy static --phases "2000:30s,6000:30s"

# A full experiment: static (config BatchSize) vs static 8 KB on the keyby pipeline
python3 scripts/experiments/bench.py run --pipeline keyby --policy static:8192

# A controller against the baseline (on a branch that has it)
python3 scripts/experiments/bench.py run --pipeline taxi --policy batchadapt,busy,timeout
```

A full experiment with the default (CloudLab) settings takes about 45-60
minutes. For a quick local check that everything works, shrink the method:

```bash
python3 scripts/experiments/bench.py run --pipeline keyby --policy static:8192 --name smoke \
    --step-secs 12 --settle-secs 4 --fine-warmup-secs 8 --fine-steps 4 --growth 1.5 \
    --warmup-secs 10 --measure-secs 30
```

An experiment stopped half way (Ctrl+C, ssh dropped, CloudLab ended) can be
resumed; finished runs are kept:

```bash
python3 scripts/experiments/bench.py run --exp results/experiments/<name>
python3 scripts/experiments/bench.py run --exp results/experiments/<name> --retry-failed   # also redo failed runs
```

Run long experiments inside `tmux` (or with `nohup ... &`) so a dropped ssh
connection does not stop them.

## Running on CloudLab

Use x86 nodes (not m400: confluent-kafka-go does not work on ARM). Set up
node0 as usual (Go, Kafka, the repo; see the main README), then from node0:

```bash
# node0 must reach the other nodes over ssh without a password: log in to
# node0 with `ssh -A`, then accept the host keys once
for n in node1 node2 node3; do ssh -o StrictHostKeyChecking=accept-new $n hostname; done

tmux new -s bench
python3 scripts/experiments/bench.py run --pipeline taxi --policy batchadapt \
    --nodes "node1 node2 node3" --set MaxBatchSize=131072
```

With `--nodes`:

- the **source and the sink run on node0**: Kafka is at `localhost:9092`
  there, and producer and sink use the same clock, so latencies are exact;
- the **other operators go round robin over `--nodes`**, so every hop between
  operators crosses the network (the plan is in each run's `placement.txt`);
- each node only needs ssh access: the harness copies the worker binary and
  the run's `config.yaml` to `~/holobench/` on every node, starts the workers
  with the run's `HOLO_*` variables, collects their logs, and stops them.

The harness stops every running `worker`, `coordinator` and `benchProducer`
process on the nodes before each run. Do not share the nodes with another
experiment while it runs.

## What you get

```
results/experiments/<name>/
  experiment.json       everything about the experiment: command, pipeline, policies,
                        method settings, config overrides, hardware of every node, git commit
  summary.md            the tables (capacity, latency) and figures, ready for slides
  capacity_runs.csv     one row per capacity run
  latency_runs.csv      one row per latency run (p50, p95, p99, p99.9, mean, max, ...)
  capacity.png          capacity per policy (bar = mean, line = std, dots = reps)
  latency.png           p50 and p99 per policy
  latency_timeline.png  per-second p50/p99 of the first latency rep of each policy
  bin/                  the binaries every run of this experiment used
  runs/<stage>/<policy>/rep<k>/
                        config.yaml, placement.txt, env.txt (the HOLO_* variables),
                        coordinator/worker/producer logs, sink.csv, sinkhist.txt,
                        check.txt (taxi correctness), data/metricDB, result.json
```

`summary.md` example (shape only):

| policy | capacity (rec/s) | vs baseline | reps | values |
|---|---|---|---|---|
| `static` | 9100 ± 300 | | 3 | 8800, 9100, 9400 |
| `batchadapt` | 11200 ± 250 | +23.1% | 3 | 11000, 11200, 11500 |

Under each table it says whether the ranges of the reps overlap. If they do,
treat the difference as noise, or run more reps (`--reps 5`).

Commit `summary.md`, the CSVs and the figures of the experiments you present.
`runs/` and `bin/` are large and ignored by git (`results/experiments/.gitignore`).

To redo the tables and figures (e.g. after changing the analysis):

```bash
python3 scripts/experiments/bench.py report results/experiments/<name>
python3 scripts/experiments/analyze.py run results/experiments/<name>/runs/latency/static/rep1   # one run, phase by phase
```

## Options

Run `python3 scripts/experiments/bench.py run -h` for all of them.

| Option | Default | Meaning |
|---|---|---|
| `--pipeline` | | `keyby`, `mapfilter` or `taxi` (files in `pipelines/`) |
| `--policy` | | a policy file name, `static:<bytes>`, or several: `a,b` |
| `--baseline` | `static` | the static baseline: `static` or `static:<bytes>` |
| `--nodes` | (local) | other CloudLab nodes, e.g. `"node1 node2 node3"` |
| `--set KEY=VALUE` | | `config.yaml` change for every policy (repeatable), e.g. `MaxBatchSize=131072`, `PendingBatchTimeoutInterval=100ms` |
| `--par OP=N` | pipeline file | operator parallelism, e.g. `--par routeStats=1` |
| `--env HOLO_X=V` | | extra `HOLO_*` variable for every policy |
| `--reps` | 3 | repetitions of the fine capacity ramp and of the latency runs |
| `--healthy` | 0.7 | latency rate = this × baseline capacity |
| `--rate` | | latency stage at this rate instead (skips capacity; say so when you report it) |
| `--step-secs` / `--settle-secs` | 30 / 10 | ramp step length / first seconds of a step not judged |
| `--capacity-start` / `--capacity-max` | pipeline file | range of the coarse ramp |
| `--growth` / `--fine-steps` | 1.3 / 6 | coarse ramp factor / number of fine steps |
| `--warmup-secs` / `--measure-secs` | 30 / 120 | latency run: warm-up (not measured) / measured window |
| `--tolerance` / `--latency-cap-ms` | 0.05 / 2000 | what "keeps up" means, see below |

Other subcommands: `capacity` (step 1 only), `latency` (step 2 only, needs
step 1 in the same `--exp`), `once`, `report`, `list`.

## Adding a pipeline or a policy

**A policy** is a file `policies/<name>.env`:

```bash
DESCRIPTION="What it does, one line"
HOLO_CONTROLLER=mypolicy          # any HOLO_* variables: passed to every worker
REQUIRES_LOG="my policy on"       # regex of a worker log line proving it runs
SIZE_LOG="\[MINE\] (?P<op>\S+): \d+ -> (?P<size>\d+)"   # optional: batch size changes
```

Your controller code reads its `HOLO_*` variables (like
`thresholdController.go` reads `HOLO_CONTROLLER`) and logs the
`REQUIRES_LOG` line when it starts. Lines starting with `CFG_` (e.g.
`CFG_PendingBatchTimeoutInterval=50ms`) change `config.yaml` for that policy
only; avoid them unless the config value *is* the policy, since then it is
no longer the only difference from the baseline.

**A pipeline** is Go code plus a file `pipelines/<name>.env`:

1. Write the dataflow (see `batchExperiments/taxiPipeline/`). Its Kafka source
   reads `tuple.Tuple3[int64, int64, string]` (creation time ns, sequence
   number, payload) from the topic in `HOLO_KAFKA_TOPIC`, and its sink calls
   `benchkit.NewLatencySink().Observe(record.V1)` for every record
   (`batchExperiments/benchkit/`).
2. Add it to `user/user.go` under a `HOLO_QUERY` name.
3. Write the `.env` file: `HOLO_QUERY`, `OPERATORS` (names exactly as in the
   dataflow, with parallelism), `SELECTIVITY` (sink records per produced
   record), `PRODUCER_ARGS` (`-payload filler -size N` or
   `-payload file -file <path>`), `CAPACITY_START`, `CAPACITY_MAX`. See
   `pipelines/taxi.env`.

## How it works

```mermaid
flowchart LR
    subgraph node0
        B["bench.py<br/>(plans, judges, reports)"] --> R["run_once.sh<br/>(one run)"]
        R --> P["bin/benchProducer<br/>load phases"]
        P --> K[("Kafka")]
        K --> S["source task"]
        SK["sink task<br/>benchkit.LatencySink"]
    end
    S --> O1["operator tasks<br/>(node1..N, or local)"] --> SK
    SK -->|"[SINK] / [SINKHIST] lines"| B
    P -->|"[PHASE] lines"| B
```

Files:

| File | Role |
|---|---|
| `bench.py` | the command line: builds, plans the runs, watches ramps, computes capacity and the healthy rate, resumes, checks hardware |
| `run_once.sh` | one run: topic, coordinator, workers (local or over ssh), deploy, priming, producer, drain, log collection, cleanup |
| `analyze.py` | reads a run's logs, judges a time window, computes percentiles, writes `summary.md`, CSVs and figures |
| `pipelines/*.env`, `policies/*.env` | what can be tested |
| `cmd/benchProducer/` (Go) | the one producer for all pipelines: load phases, filler or file payload, logs the rate it really reached |
| `batchExperiments/benchkit/` (Go) | the shared latency sink (and phase parser) |

**One run** (`run_once.sh`): create a fresh topic, start the coordinator and
the workers, deploy, send a small priming load and wait until it reaches the
sink (the Kafka source needs 2-20 s to join on a fresh topic; without priming
that shows up as a fake latency spike), then start the real load. After the
producer ends, wait until the sink has been quiet for 3 s, check that every
process is still alive and that nothing panicked, collect the logs, delete the
topic.

**Keeping up.** A step (or a latency run) counts as *kept up* when, over its
window after the first `--settle-secs`:

1. the sink receives at least 95% (`--tolerance`) of the expected rate
   (input rate × `SELECTIVITY`),
2. the per-second p50 latency is not growing: its linear trend over the window
   adds at most max(200 ms, 50% of the median p50). A growing latency means a
   queue is building up somewhere, even if the sink rate still looks fine;
3. the median p50 is at most `--latency-cap-ms`.

**Capacity search.** The coarse ramp goes from `CAPACITY_START` up by
`--growth` per step; `bench.py` judges each step as soon as it ends and stops
the producer at the first step that does not keep up (overloaded steps would
only fill Kafka). It gives a range: kept up at *good*, not at *bad*. Then the
fine ramp (repeated `--reps` times) warms up at 0.5 × good and climbs in
`--fine-steps` equal steps from 0.8 × good to bad. One rep's capacity is the
last step that kept up; the reported capacity is the mean over the reps.

**Latency.** Constant rate = `--healthy` × the baseline's mean capacity, the
same for every policy. The first `--warmup-secs` are dropped (controllers
need time to settle). Percentiles come from the sink's latency histograms
(2%-wide buckets, `[SINKHIST]`) merged over the measured window, so p99 is the
p99 of all records in the window, not an average of per-second p99s.

**Correctness.** The taxi sink checks per route that the trip count goes up by
exactly 1 (no lost, duplicated or reordered records); the latency table shows
the violations (must be 0). For every latency run, `delivered_ratio` in
`latency_runs.csv` is records at the sink / (records sent × selectivity),
which should be about 1.0.

## Troubleshooting

- **`policy X not active`**: the branch you built has no such controller, or
  its start log line changed; check `REQUIRES_LOG` in `policies/X.env`.
- **`did not keep up even at N rec/s`**: lower `--capacity-start`.
- **`kept up up to --capacity-max`**: raise `--capacity-max`.
- **Steps marked `invalid` (producer is the bottleneck)**: the producer could
  not send that fast. The capacity is reported as a lower bound. Use more
  operator parallelism only if you want to measure higher, or accept the
  bound.
- **`no record reached the sink within 120s of priming`**: look at the run's
  `coordinator.log` and `worker_*.log`; usually Kafka is down or a worker
  could not reach the coordinator (on CloudLab: `--coord-ip`).
- **`this experiment was started on other hardware`**: start a new experiment;
  its baseline must be measured on the new machines.
- **Kafka disk filling up**: runs delete their topics; if runs were killed,
  `kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic 'bench-.*'`.
- **Leftover processes after Ctrl+C**: `pkill -x worker; pkill -x coordinator; pkill -x benchProducer`
  (and `ssh nodeN pkill -x worker` on the other nodes). The next run does this too.
