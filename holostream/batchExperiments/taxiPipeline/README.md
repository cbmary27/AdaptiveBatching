# Benchmark 1: taxi pipeline (simple, real work)

A linear pipeline over real NYC taxi trips, with four operators that do real
work per record (no busy-wait). Used to compare static batch sizes with the
batch size controller under varying load.

## Pipeline

`kafkaSource -> parse -> clean -> tripMetrics -> routeStats -> sink` (by default parallelism 1 each, routeStats 2 = 7 workers)

| Operator      | Type        | Work per record                                                                                                   | Output record          |
| ------------- | ----------- | ----------------------------------------------------------------------------------------------------------------- | ---------------------- |
| `kafkaSource` | KafkaSource | reads one CSV line                                                                                                | raw line, ~170 B       |
| `parse`       | Map         | splits the line, parses 2 date-times, 2 ints and 5 floats                                                         | `Trip` (12 fields)     |
| `clean`       | Filter      | drops unparsable lines and trips with a bad distance, duration, passenger count, speed or a point outside the grid | `Trip`                 |
| `tripMetrics` | Map         | grid cells and route ID (same grid as `query/taxi`), haversine distance, speed, fare estimate, pickup hour         | `Ride` (7 fields, ~50 B) |
| `routeStats`  | StatefulMap | keyed by route ID: running count, mean distance, mean speed, total fare, kept in the state backend (`config.yaml`) | `RouteStats`           |
| `sink`        | Sink        | logs `[SINK] unix_ms,count_per_sec,total,p50_ms,p99_ms,max_ms` every second (same format as the map-filter pipeline) | -                      |

The record size shrinks along the pipeline (~170 B raw line -> ~50 B ride), so
the same batch size in bytes holds a different number of records at each stage.

Code: `taxiPipeline.go` (dataflow and operators), `helpers.go` (env knobs, rate
phases, latency sink), `producer/producer.go` (Kafka producer).

## Data and workload

The producer replays `query/taxi/tripData/taxi_trips.csv` (~6,000 trips, header
skipped) one line per Kafka record, looping over the file. Each record carries
its creation time (ns), so the sink measures end-to-end latency including the
time in Kafka.

The load is a list of phases, `rate:duration,...` in records/s, e.g.
`20000:60s,80000:30s,10000:60s`. Records are spread evenly: the records due are
sent every 10 ms tick.

The file has 6,007 trips; `clean` keeps 5,808 of them (96.7 %), which form
4,167 distinct routes (the busiest route has 9 trips, so there are no hot
keys). The sink therefore receives about 96.7 % of what the producer sends.

## Setup

Kafka (KRaft mode) must run on `localhost:9092` on the node that runs the
script (the scripts look for it in `~/kafka_2.13-3.9.0`, or `kafka-topics.sh`
on the `PATH`):

```bash
cd ~/kafka_2.13-3.9.0
# first time only: format the storage
bin/kafka-storage.sh format -t "$(bin/kafka-storage.sh random-uuid)" -c config/kraft/server.properties
# start it (again after every reboot of the node)
bin/kafka-server-start.sh -daemon config/kraft/server.properties
nc -z localhost 9092 && echo "Kafka up"
```

Every run creates its own topic (`taxi-<time>`), and a 5-minute run sends
about 14 million records (a few GB) into Kafka. Delete the old topics now and
then, or the disk fills up:

```bash
~/kafka_2.13-3.9.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic 'taxi-.*'
df -h ~
```

The scripts build everything they need (`make build_worker build_coordinator
build_client build_taxi_producer`), so Go and make must be installed. For
several nodes see [Run (multiple nodes)](#run-multiple-nodes).

## Batch size and policies

- A **static batch size** comes from `BatchSize` in `config.yaml` (bytes):
  `sed -i 's/^BatchSize:.*/BatchSize: 2048/' config.yaml`.
- A **batch size policy** (controller) is whatever your branch turns on. The
  scripts pass every `HOLO_*` variable of your shell to all workers, so a policy
  switched on by an environment variable works as is, e.g.
  `HOLO_MY_POLICY=1 PHASES="..." ./scripts/batching/run_taxi.sh`. (On the
  `threshold-backchannel` branch it is `HOLO_CONTROLLER=1`, and `HOLO_FILL_LOG=1`
  logs the fill statistics every second; on other branches both do nothing.)
- The policy's bounds are `MinBatchSize` and `MaxBatchSize` in `config.yaml`.
  On `main` the max is 32768 (32 KB); our runs used 131072 (128 KB), so set it
  the same if you want to compare with them.

## Run (one node)

```bash
# static batch size from config.yaml
PHASES="20000:60s,80000:30s,10000:60s" ./scripts/batching/run_taxi.sh

# with a batch size policy (here: the threshold controller)
HOLO_CONTROLLER=1 HOLO_FILL_LOG=1 PHASES="20000:60s,80000:30s,10000:60s" ./scripts/batching/run_taxi.sh
```

| Setting                 | Default     | Meaning                                 |
| ----------------------- | ----------- | --------------------------------------- |
| `PHASES`                | `10000:60s` | producer load phases                    |
| `LABEL`                 | `taxi`      | prefix of the log folder `logs/<LABEL>_<time>` |
| `PARSEPAR` `CLEANPAR` `METRICSPAR` | 1 | parallelism per operator |
| `STATSPAR` | 2 | parallelism of `routeStats` (keyBy by route over the tasks; `STATSPAR=1` for the earlier runs' setup) |
| `DRAIN_SECS`            | 20          | wait after the producer finishes        |

Output in `logs/<LABEL>_<time>/`: `settings.txt` (phases, parallelism,
`HOLO_*` variables, batch settings from `config.yaml`), `worker_*.log`,
`producer.log`, `coordinator.log`, `sink.csv` (the `[SINK]` lines) and
`metricDB/` (the framework metrics database of the run). Each run starts with
an empty `data/metricDB` and an empty `data/pebble` (the routeStats state).

## Run (multiple nodes)

`scripts/batching/run_taxi_mn.sh` takes the same settings plus `NODES`. Run it
on node0, where Kafka runs. It expects the CloudLab node names (`node0`,
`node1`, ...; resolved with `getent hosts`), and node0 must reach the other
nodes over ssh without a password: ssh to node0 with `-A` (agent forwarding).
Check before the first run (answer `yes` to new host keys):

```bash
for n in node1 node2 node3 node4; do ssh -o StrictHostKeyChecking=accept-new $n hostname; done
```

Then:

```bash
NODES="node1 node2 node3 node4" PHASES="20000:60s,80000:30s,10000:60s" ./scripts/batching/run_taxi_mn.sh
```

- `kafkaSource` and `sink` run on node0: Kafka is at `localhost:9092`, and the
  sink uses the same clock as the producer, so the latencies stay exact. The
  other operators go round robin over `NODES`, so every hop crosses the
  network. With the defaults (7 tasks) `parse`, `clean`, `tripMetrics` and the
  first `routeStats` task get node1-node4, the second `routeStats` task node1.
- Each node gets a run folder `~/mn_taxi/<LABEL>_<time>/` with the binaries, a
  generated `config.yaml` and `placement.txt`. The generated config is a copy
  of `./config.yaml` (batch size etc. come from it) with the coordinator
  address set to node0 and the custom placement; `./config.yaml` is not
  changed.
- `logs/<LABEL>_<time>/` gets the logs of all nodes (`worker_<node>_<i>.log`),
  the placement, the generated config, the metric DB, and in `settings.txt`
  the nodes and their IPs. It also tries `chronyc tracking` for the clock
  offsets, but chronyc is not installed on the CloudLab nodes, so it shows
  `n/a`. Communication times are measured across node clocks; the end-to-end
  latency is not affected (producer and sink both run on node0).
- The workers on the other nodes are stopped at the end of the run (and at the
  start of the next one). If a run is aborted, check with
  `for n in node1 node2 node3 node4; do ssh -n $n pgrep -xc worker; done`
  (all 0) and stop leftovers with `ssh -n <node> pkill -x worker`.

## Checking a run

```bash
d=$(ls -td logs/<LABEL>_*/ | head -1)
tail -2 ${d}coordinator.log                 # ends with "All tasks deployed and running!"
grep -il "panic\|fatal" ${d}*.log           # nothing
grep -h "\[CHECK\]" ${d}worker_*.log | tail -2
```

- **`[CHECK]` (correctness):** the sink checks every record. Per route, the
  trip count must go up by exactly 1 from one record to the next; a jump means
  lost records, a repeat or a step back means a duplicate or reordering. Every
  10 s it logs `[CHECK] records N, routes R, violations V, checksum C`, and the
  first 10 violations one by one (`[CHECK] route ...: expected count ..., got
  ...`). **`violations` must be 0.** With `routeStats` parallelism 2 this also
  checks the keyBy: a route split over both tasks would show up as violations.
- **Record count:** the sink total (third column of the last `[SINK]` line)
  should be about 96.7 % of `records_emitted` in `producer.log`. It is a bit
  short because the sink's last, partial second is never logged.
- **Keeping up:** in each phase the sink's `count_per_sec` should be about
  0.967 x the producer rate, and p50 should stay flat. A p50 that keeps
  growing second after second means the pipeline is falling behind.
- **Split between the two `routeStats` tasks:** the keyBy uses consistent
  hashing with only 5 tokens per task (`HashPartitionNumTokens` in
  `config.yaml`), so the routes may not split 50/50. With `HOLO_FILL_LOG=1`
  (threshold-backchannel) each task's `[FILL] routeStats ... KB/s` shows its
  share.

## Finding the rates

The work per record is much higher than in the runtime test, so its rates do
not apply. Start with a capacity ramp (e.g.
`5000:30s,20000:30s,40000:30s,60000:30s,80000:30s,100000:30s`) and look for the
phase where the sink falls behind the producer; then set the experiment phases
relative to that maximum.

For orientation, measured with `routeStats` parallelism 1 (the earlier setup,
`STATSPAR=1`; parallelism 2 will be higher) and `MaxBatchSize` 128 KB:

| Setup   | Highest sink rate (records/s)                                        |
| ------- | -------------------------------------------------------------------- |
| 1 node  | about 150k (static 32 KB), about 106k (static 2 KB)                  |
| 5 nodes | at least 121k (static 32 KB, kept up at 125k input), about 85k (static 2 KB) |

(Producer rate = sink rate / 0.967.)

Phases we used: 1 node `5000:60s,75000:60s,140000:60s,20000:60s,180000:30s,5000:60s`,
5 nodes `5000:60s,50000:60s,95000:60s,15000:60s,125000:30s,5000:60s`.
