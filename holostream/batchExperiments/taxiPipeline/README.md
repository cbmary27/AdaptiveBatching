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

## Run (one node)

Kafka must be running on `localhost:9092`.

```bash
# static batch size from config.yaml
PHASES="20000:60s,80000:30s,10000:60s" ./scripts/batching/run_taxi.sh

# with the batch size controller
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
`producer.log`, `coordinator.log` and `sink.csv` (the `[SINK]` lines).

## Run (multiple nodes)

`scripts/batching/run_taxi_mn.sh` takes the same settings plus `NODES`. Run it
on node0, where Kafka runs (ssh to node0 with `-A`, so it can reach the other
nodes):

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
  the nodes, their IPs and their clock offsets (`chronyc tracking`). The
  communication times are measured across node clocks, so check the offsets.

## Finding the rates

The work per record is much higher than in the runtime test, so its rates do
not apply. Start with a capacity ramp (e.g.
`5000:30s,20000:30s,40000:30s,60000:30s,80000:30s,100000:30s`) and look for the
phase where the sink falls behind the producer; then set the experiment phases
relative to that maximum.
