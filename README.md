# Adaptive batching in HoloStream (CS551 Fall 2026, Team 8)

HoloStream sends records between workers in batches. Out of the box a batch
is sent when it reaches a fixed size (32 KB) or when a fixed 200 ms timer
fires. One fixed setting can't suit every load: at low load, records wait for
the timer, and under heavy load, small batches waste CPU on per-batch costs.

This project makes batching **adaptive**. A controller inside each worker
changes the batch size, or the flush timeout, at runtime from what it
measures (input rate, how busy the receiver is), without losing, duplicating
or corrupting records.

- [Results at a glance](#results-at-a-glance)
- [What we built](#what-we-built)
- [Repository map](#repository-map)
- [Running the tests](#running-the-tests)
- [Quick start: one run of each pipeline on CloudLab](#quick-start-one-run-of-each-pipeline-on-cloudlab)
- [Reproducing all results and figures](#reproducing-all-results-and-figures)
- [More documentation](#more-documentation)

## Results at a glance

CloudLab, 4 x86 nodes (Xeon E5-2450), 3 runs per policy, every policy
compared with a static baseline (32 KB, 200 ms) measured in the same
experiment. There were 0 lost or duplicated records in every run.

Latency at 70% of the static baseline's capacity, p50 / p99 in ms (lower is better):

| pipeline (rate, rec/s) | static | batchadapt | busy | timeout |
|---|---|---|---|---|
| taxi (89.1k) | 43 / 95 | 45 / 77 (p99 -18%) | 59 / 174 (p99 +85%) | 42 / 75 (p99 -21%) |
| skewed keyBy (96.5k) | 31 / 213 | 23 / 59 (p99 -72%) | 15 / 55 (p99 -74%) | 34 / 70 (p99 -67%) |
| join (13.7k) | 358 / 522 | 60 / 143 (p99 -73%) | 31 / 162 (p99 -69%) | 152 / 230 (p99 -56%) |

Capacity (highest input rate the pipeline keeps up with): no controller
costs capacity on taxi, and batchadapt and timeout raise skew's capacity by
13%. On join, batchadapt loses 8% and busy loses 14%. At low load (10k rec/s),
every controller cuts taxi's p50 from 207 ms (static) to between 23 and 69 ms.

![Skewed keyBy: batchadapt handles 13% more load with 72% lower p99](holostream/figures/1_headline_skew.png)

All result tables are in [`holostream/results/final/`](holostream/results/final/README.md)
and all figures are in [`holostream/figures/`](holostream/figures/).

## What we built

| Piece | What it does | Code | How to turn it on |
|---|---|---|---|
| Runtime batch size | Lets the keyBy and round-robin collectors change their batch size (per downstream channel for keyBy) while the job runs, with no lost records | `holostream/api/collector/batchSize.go`, `keybyCollector.go`, `roundRobinCollector.go`; test in `holostream/test/runtimeBatchSizeTest/` | used by the controllers below |
| **batchadapt** (rate controller with adaptive fill time) | size = input rate x target fill time D. D moves between 5 and 40 ms with the receiver's busy share: small when it is idle (low latency), larger when it is busy (more capacity) | `holostream/api/collector/batchRateController.go` | `HOLO_CONTROLLER=batchrate HOLO_BATCH_RATE_ADAPT=1` (policy `batchadapt`) |
| **busy** controller | Doubles the batch when the receiver is more than 80% busy and halves it below 50%. It keeps a change only if it helped | `holostream/api/collector/busyController.go` | `HOLO_BUSY_CONTROLLER=1` (policy `busy`) |
| **timeout** controller | Keeps the size fixed and adapts the pending-batch flush timeout (10-200 ms) to the input rate | `holostream/api/controller/timeout_controller.go` | config `EnableAdaptiveTimeoutController: true` (policy `timeout`) |
| Load signals | Receivers report how busy they are, and senders count the bytes sent per channel | `holostream/internal/network/downstream.go` | always on |
| Experiment harness | One command measures capacity and latency of a policy against static batching, on one machine or on CloudLab | `holostream/scripts/experiments/` | see below |
| Benchmark pipelines | taxi (real NYC trips), skewed keyBy (80% of readings from one device), join (two taxi streams), plus the synthetic keyby and map-filter ones | `holostream/batchExperiments/`, `holostream/query/taxi/` | `--pipeline <name>` |

Only one controller runs at a time. The harness enforces this, and
`batchrate` refuses to start if `HOLO_BUSY_CONTROLLER` is also set.
`batchrate`, `batchrate5`, `batchrate10`, `batchtarget` and `threshold` are
earlier versions that we kept for comparison. The four policies above are the
ones we present.

## Repository map

| Path | Contents |
|---|---|
| `DESIGN.md` | Design document |
| `holostream/` | HoloStream source code with our changes (Go). All commands below run from here |
| `holostream/scripts/experiments/` | Experiment harness: `bench.py`, `pipelines/*.env`, `policies/*.env` ([README](holostream/scripts/experiments/README.md)) |
| `holostream/scripts/low_rate_experiments/` | Low-load (ramp-down) experiment ([README](holostream/scripts/low_rate_experiments/README.md)) |
| `holostream/scripts/spike/` | Load-spike experiment ([README](holostream/scripts/spike/README.md)) |
| `holostream/scripts/figures/` | Scripts that rebuild every presentation figure from `results/final/` |
| `holostream/scripts/run_tests.sh` | Runs the Go tests that cover our changes |
| `holostream/results/final/` | Our final result tables and how to rerun each experiment ([README](holostream/results/final/README.md)) |
| `holostream/figures/` | The figures from our final presentation |
| `holostream/scripts/cloudlab/setup.sh` | Prepares a fresh CloudLab node0 (packages, Go, Kafka, build) |
| `holostream/ControllerFinalResults/` | Earlier result summaries from teammates' clusters (busy, timeout) |
| `Deliverables/` | Final presentation slides and midterm slides (PDF) |
| `MidtermResults/` | Midterm results (static batching study) |

## Running the tests

On Linux or WSL, you need Go 1.25 (`go.mod` names the exact version) and a C compiler (the
Kafka client library uses cgo; `sudo apt install build-essential`). Kafka is
not needed. From `holostream/`:

```bash
bash scripts/run_tests.sh
```

This takes about a minute. It runs the unit tests (collectors with runtime
batch size and flush paths, timeout controller, keyBy partitioning, wire
format) and then in-process pipeline tests. Those start a coordinator and
workers on localhost: runtime batch-size changes with no lost records,
keyBy, a stateful counter, and the taxi query's correctness and rate tests.
The pipeline tests use fixed ports, so the script runs them one at a time. To
run a single one yourself:
`go test -count=1 -run '^TestRuntimeBatchSize$' ./test/runtimeBatchSizeTest`.

## Quick start: one run of each pipeline on CloudLab

This runs each of the three final pipelines once with all four policies
(static, batchadapt, busy, timeout) at a fixed input rate. It takes about
45 minutes in total.

### 1. Start a CloudLab experiment

Use the `small-lan` profile with **4 nodes** on an **x86** hardware type
(we used Xeon E5-2450 nodes). Don't use `m400`: it is ARM, and the Kafka client
library doesn't work there. You get `node0` (Kafka, coordinator, source,
sink) and `node1`-`node3` (the other operators).

### 2. Log in to node0 and set it up

From your laptop (`-A` forwards your ssh key, so node0 can clone the repo
and reach the other nodes; keep this window open while experiments run):

```bash
ssh -A <username>@<node0-hostname>
```

On node0:

```bash
git clone git@github.com:CS-551/Fall26-Team-8.git
cd Fall26-Team-8/holostream
bash scripts/cloudlab/setup.sh        # packages, Go, Kafka (background), config.yaml, build; about 5 min
source ~/.bashrc                 # puts go on the PATH
make skew_data                   # input file for the skew pipeline (data/skew_hot80.csv)
```

### 3. Check the other nodes

```bash
for n in node1 node2 node3; do ssh -o StrictHostKeyChecking=accept-new $n hostname; done
# Network check: each line should show well over 50 MB/s
for n in node1 node2 node3; do echo $n; dd if=/dev/zero bs=1M count=300 2>&1 | ssh $n 'cat > /dev/null' 2>&1 | tail -1; done
```

The `dd` line matters. On one of our clusters, a node with a broken link
(8 MB/s) made every run fail. If one node is slow, reboot it from the CloudLab page or leave
it out of `--nodes`.

### 4. Run

Start `tmux` so a dropped ssh connection doesn't stop the runs, then run
the three commands one after the other:

```bash
tmux new -s bench

python3 scripts/experiments/bench.py latency --pipeline taxi --rate 89100 --name quick-taxi \
    --policy batchadapt,busy,timeout --nodes "node1 node2 node3" --reps 1 --warmup-secs 60 --measure-secs 60

python3 scripts/experiments/bench.py latency --pipeline skew --rate 96500 --name quick-skew \
    --policy batchadapt,busy,timeout --nodes "node1 node2 node3" --reps 1 --warmup-secs 60 --measure-secs 60

python3 scripts/experiments/bench.py latency --pipeline join --rate 13700 --name quick-join \
    --policy batchadapt,busy,timeout --nodes "node1 node2 node3" --reps 1 --warmup-secs 60 --measure-secs 60
```

Each command runs static first, then the three controllers, and takes about
15 minutes. The static baseline is always included, so you don't need to list it.

The rates are 70% of the static capacity we measured on E5-2450 nodes. On
other hardware, use `bench.py run` instead of `latency --rate`. It first
measures each policy's capacity, then runs the latency stage at 70% of the
static capacity it found.

### 5. Read the results

Each experiment writes `results/experiments/<name>/summary.md` (tables, with
a row per policy and the correctness check), CSVs, and the logs of every run.

```bash
cat results/experiments/quick-taxi/summary.md
```

You should see the same pattern as in [Results at a glance](#results-at-a-glance).
One run per policy is noisier than our 3-run means.

### If a run fails

- **Resume:** add `--exp results/experiments/<name> --retry-failed` to the same
  command. Finished runs are kept, and only failed ones run again.
- **Clean the workers first:** a failed run can leave old state on the worker
  nodes, which then shows up as correctness violations in the next run. Clear it with:
  `for n in node1 node2 node3; do ssh $n 'rm -rf ~/holobench/*'; done`
- **"ssh to node1 failed":** the forwarded ssh key is gone, because the laptop
  window was closed. Log in again with `ssh -A`, start a new `tmux`, and resume.
- **Known issue:** about 1 run in 12 crashes with `out of memory` in a worker.
  A corrupted batch header on the wire makes it allocate a huge buffer. It
  isn't related to the policy. Resume with `--retry-failed`. A checksum on the
  wire format would catch this (future work).

## Reproducing all results and figures

- **Figures (no CloudLab):** `cd holostream && bash scripts/figures/make_figures.sh` (needs matplotlib: `pip install matplotlib` or `sudo apt install python3-matplotlib`)
  rebuilds all 16 presentation figures in `holostream/figures/` from the
  committed result tables.
- **Experiments:** [`holostream/results/final/README.md`](holostream/results/final/README.md)
  lists the exact command behind every experiment: capacity and latency on
  taxi, skew and join, the low-load ramp-down, and the spike. It also says
  which figure each experiment feeds. The full set takes about 12 hours of
  CloudLab time.

## More documentation

- [Experiment harness](holostream/scripts/experiments/README.md): how the
  capacity and latency method works, all options, adding a pipeline or policy.
- [Low-load experiment](holostream/scripts/low_rate_experiments/README.md) and
  [spike experiment](holostream/scripts/spike/README.md).
- Midterm - [HoloStream and running a pipeline by hand](holostream/README.md).
