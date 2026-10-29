# Experiment 3: Workload spike (Kafka map-filter, static batching)

Static-batching baseline under a sudden load spike: the offered load goes
4,000 -> 12,000 -> 3,000 records/s over 300 s. Put this file at
`batchExperiments/mapFilterPipeline/README.md`.

## Pipeline

`kafkaSource -> mapper -> filter -> sink` (parallelism 1 each = 4 workers, one shared Kafka topic).

| Operator      | Work per record  | Notes                                                                                                |
| ------------- | ---------------- | ---------------------------------------------------------------------------------------------------- |
| `kafkaSource` | none             | reads the topic                                                                                      |
| `mapper`      | 100 µs busy-wait | caps the mapper at about 10k rec/s, so the 12k spike overloads it                                    |
| `filter`      | 20 µs busy-wait  | keeps `HOLO_FILTER_KEEP_PCT` % of records (default 50), so sink input is about half of source output |
| `sink`        | none             | logs `[SINK] unix_ms,count_per_sec,total,p50_ms,p99_ms,max_ms` every second                          |

Code: `Kafkamapfilter.go`, `helpers.go`, `latency.go` (all `package batching`).

## Workload

| Phase    | Time      | Offered load | Producer flags                               |
| -------- | --------- | ------------ | -------------------------------------------- |
| Baseline | 0-180 s   | 4,000 rec/s  | `-initial-rate 4000 -initial-duration 180s`  |
| Spike    | 180-215 s | 12,000 rec/s | `-spike-rate 12000 -spike-duration 35s`      |
| Recovery | 215-300 s | 3,000 rec/s  | `-recovery-rate 3000 -recovery-duration 85s` |

Phase durations must add up to `-duration` (300 s).

## Settings

| Setting                | Value                   | Where                                  |
| ---------------------- | ----------------------- | -------------------------------------- |
| `HOLO_KAFKA_TOPIC`     | `<topic>` (new per run) | coordinator and every worker           |
| `HOLO_FILTER_KEEP_PCT` | 50 (default)            | optional, coordinator and every worker |
| `MetricsInterval`      | `200ms`                 | `config.yaml` on every node            |
| `TaskPlacementPolicy`  | `"custom"`              | `config.yaml` on node0                 |
| Record size            | 100 bytes (`-size 100`) | producer                               |

## Layout (CloudLab `small-lan`)

| Node  | LAN IP    | Runs                                                                  |
| ----- | --------- | --------------------------------------------------------------------- |
| node0 | 10.10.1.1 | Kafka, coordinator, kafkaSource (worker A), sink (worker B), producer |
| node1 | 10.10.1.2 | mapper                                                                |
| node2 | 10.10.1.3 | filter                                                                |
| node3 | 10.10.1.4 | not used                                                              |

One terminal per item: node0 x5 (Kafka, coordinator, worker A, worker B, free), node1, node2.

## How to run on CloudLab

Replace `<topic>` (new for every run), `<username>`, `<node0-hostname>`.

**0. Pull (node0, node1, node2)**

```bash
cd ~/Fall26-Team-8 && git fetch origin && git reset --hard origin/<branch>
```

**1. Configure.** node0, node1, node2 (`config.yaml`):

```bash
cd ~/Fall26-Team-8/holostream
sed -i "s/^CoordinatorAddr: .*/CoordinatorAddr: 10.10.1.1:8888/" config.yaml
sed -i "s/^CoordinatorAPIAddr: .*/CoordinatorAPIAddr: 10.10.1.1:9999/" config.yaml
sed -i "s/^CoordinatorMetricCollectorAddr: .*/CoordinatorMetricCollectorAddr: 10.10.1.1:8887/" config.yaml
sed -i 's/^MetricsInterval: .*/MetricsInterval: 200ms/' config.yaml
```

node0 only (placement):

```bash
sed -i 's/^TaskPlacementPolicy: .*/TaskPlacementPolicy: "custom"/' config.yaml
printf "kafkaSource: 10.10.1.1\nmapper: 10.10.1.2\nfilter: 10.10.1.3\nsink: 10.10.1.1\n" > scripts/taskPlacement/customPlacement.txt
```

**2. Build.** node0:

```bash
cd ~/Fall26-Team-8/holostream
make build_worker build_coordinator build_client
go build -o ./bin/batchingProducer ./batchExperiments/mapFilterPipeline/producer
```

node1, node2: `cd ~/Fall26-Team-8/holostream && make build_worker`

**3. Kafka (node0, Kafka tab, leave running)**

```bash
cd ~/Fall26-Team-8/holostream
ss -ltn | grep 9092 || bash scripts/kafka/deployKafkaNode.sh 10.10.1.1
```

**4. Topic (node0, free terminal)**

```bash
KT=$(find ~ -name kafka-topics.sh -path '*bin*' 2>/dev/null | head -1)
$KT --bootstrap-server localhost:9092 --create --topic <topic> --partitions 1 --config message.timestamp.type=LogAppendTime
```

**5. Coordinator (node0, coordinator tab)**

```bash
cd ~/Fall26-Team-8/holostream && export HOLO_KAFKA_TOPIC=<topic> && rm -rf data && ./bin/coordinator 2>&1 | tee coordinator.log
```

**6. node0 workers (worker A tab, worker B tab)**

```bash
cd ~/Fall26-Team-8/holostream && export HOLO_KAFKA_TOPIC=<topic> && ./bin/worker 8900 8901 2>&1 | tee worker_a.log
cd ~/Fall26-Team-8/holostream && export HOLO_KAFKA_TOPIC=<topic> && ./bin/worker 8910 8911 2>&1 | tee worker_b.log
```

**7. node1 and node2 workers (one terminal each)**

```bash
cd ~/Fall26-Team-8/holostream && export HOLO_KAFKA_TOPIC=<topic> && rm -rf data && ./bin/worker 8900 8901 2>&1 | tee worker.log
```

**8. Deploy and produce (node0, free terminal)**

```bash
cd ~/Fall26-Team-8/holostream
grep -i "worker id" coordinator.log           # exactly 4 (IDs 0-3)
./bin/client deploy
grep -A 12 "Placement plan" coordinator.log   # kafkaSource+sink node0, mapper node1, filter node2
```

Wait for `All tasks deployed and running!`, then start the producer (about 5 min):

```bash
./bin/batchingProducer -workload spike -duration 300s -topic <topic> -size 100 \
  -initial-rate 4000 -initial-duration 180s \
  -spike-rate 12000 -spike-duration 35s \
  -recovery-rate 3000 -recovery-duration 85s 2>&1 | tee producer.log
```

Optional, second terminal on node0: `tail -f worker_a.log worker_b.log | grep SINK`

**9. Save (node0), about 30 s after the producer finishes, before stopping anything**

```bash
cd ~/Fall26-Team-8/holostream
R=~/results/kmf/spike_4k-12k-3k/<run-name>      # e.g. run1_static_300s
mkdir -p $R
cp -r data/metricDB worker_a.log worker_b.log coordinator.log producer.log $R/
(echo "unix_ms,count,total,p50_ms,p99_ms,max_ms"; grep -h "\[SINK\]" worker_a.log worker_b.log | sed 's/.*\[SINK\] //') > $R/sink.csv
```

Then `Ctrl+C` the coordinator and every worker (leave Kafka running). Download on your laptop:

```bash
mkdir -p ~/HoloStream-results
scp -r <username>@<node0-hostname>:~/results/kmf ~/HoloStream-results/
```

### Single machine (alternative)

`./scripts/batching/run_kmf_spike.sh` sets the spike parameters and calls `run_kmf.sh` (all processes on one machine, so use `TaskPlacementPolicy: "random"`, not the CloudLab placement). Do not press Ctrl+C during the run.

## Output

| File                                              | Contents                                                                                                                     |
| ------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `metricDB/metricCollector.db`                     | framework metrics: input/output rate, idle rate, backpressure, queue time, processing time (one row per metric every 200 ms) |
| `sink.csv`                                        | end-to-end latency (p50, p99, max) and records/s at the sink, one row per second                                             |
| `coordinator.log`, `worker_a.log`, `worker_b.log` | raw logs                                                                                                                     |
| `producer.log`                                    | producer rate and phase log                                                                                                  |

Plot in Colab: upload the three `metricCollector.db*` files and `sink.csv`, set `PHASES = [(0,180,4000,"baseline"),(180,215,12000,"spike"),(215,300,3000,"recovery")]` and `T_MAX = 315`. The sink input rate is about `HOLO_FILTER_KEEP_PCT`% of the source output rate, so the throughput panel's offered-load line applies to the source, not the sink.

## Results (fill in from your run)

| Phase    | Offered | Source out | Sink in | Mapper busy | Mapper queue | p50 | p99 |
| -------- | ------- | ---------- | ------- | ----------- | ------------ | --- | --- |
| Baseline | 4k      |            |         |             |              |     |     |
| Spike    | 12k     |            |         |             |              |     |     |
| Recovery | 3k      |            |         |             |              |     |     |

Earlier single-machine laptop run (numbers read by eye from the graph):

-  During the spike the mapper goes from about 47% to 100% busy; the filter (about 30%) and sink (about 10%) have spare capacity, so the mapper is the bottleneck.
-  Source backpressure rises to about 0.9; mapper and filter backpressure stay near 0.
-  Mapper input queue wait rises to about 570 ms; the filter's stays near 0.
-  End-to-end latency rises about 40x, from about 0.2 s (p50) to about 7 s, and keeps climbing while the overload lasts. p50 and p99 move together.
-  Throughput is capped at about 10k rec/s against 12k offered.
-  Latency returns to baseline within seconds after the load drops to 3k rec/s.

## Troubleshooting

| Symptom                                                                         | Cause / fix                                                                                                                                                                         |
| ------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `found packages ... and ...` while building                                     | every `.go` file in `mapFilterPipeline/` must say `package batching`                                                                                                                |
| `./bin/batchingProducer: No such file`                                          | build it (step 2); the Makefile has no target for it                                                                                                                                |
| `Connection refused ... :9092`                                                  | Kafka is not running (step 3)                                                                                                                                                       |
| Source logs `Unknown topic`                                                     | create the topic before deploy (step 4)                                                                                                                                             |
| Fewer than 4 workers registered                                                 | a worker cannot reach `10.10.1.1:8888`; check its `config.yaml`                                                                                                                     |
| Deploy fails with `EOF`, coordinator log says "no worker registered on this IP" | `TaskPlacementPolicy` is `custom` with CloudLab IPs on a single machine; use `random`                                                                                               |
| `panic: too small byte slice` in a worker log                                   | the mapper returned its input record; returning a copy of the record stopped the panic here (the input record comes from a reused pool, so this is the likely cause, not confirmed) |
| Sink rate is about half the source rate                                         | expected: the filter keeps 50% (`HOLO_FILTER_KEEP_PCT`)                                                                                                                             |
| Missing run output                                                              | check `coordinator.log` and the worker logs for `panic`                                                                                                                             |
