### Running Artificial Delay Experiments

Jump to setup  [setup](#cloudlab-setup-once-per-experiment)

| # | Pipeline | Setup |
|---|---|---|
| A | map-filter | 1 filter, +400µs per record after 150s |
| B | map-filter | 2 filter instances (round robin), one gets +400µs after 60s |
| C | KeyBy (In progress) | 2 stateful worker instances (KeyBy), one gets +400µs after 150s |

## Code

| Path | What it is |
|---|---|
| `holostream/batchExperiments/mapFilterPipeline/Kafkamapfilter.go` | kafkaSource → mapper (100µs) →
filter (20µs, keeps 50%) → sink |
| `holostream/batchExperiments/mapFilterPipeline/producer/` | Kafka producer for the map-filter
pipeline (`-rate`, `-duration`, `-t
| `holostream/batchExperiments/staticBatchingBenchmarks/baseline.go` | KeyBy pipeline: source →
mapper (50µs) → worker ×2 (200µs, k
| `holostream/batchExperiments/staticBatchingBenchmarks/producer/` | Kafka producer for the KeyBy
pipeline |
| `holostream/user/user.go` | selects which pipeline the coordinator and workers run |
| `holostream/metric/` | added flushRate`,`Input/OutputBufferOccupancy[conn]` |

**The artificial delay** is set per worker process through environment variables, so only
the process started with them is sl

| Variable | Meaning | Example |
|---|---|---|
| `ARTIFICIAL_DELAY` | extra CPU wo `400us` |
| `ARTIFICIAL_DELAY_AFTER` | start the delay this long after the first record | `150s` |

A slowed worker logs `[Straggler] ARTIFICIAL_DELAY=400µs after 2m30s` at startup.

**Map-filter settings** (must be the same on the coordinator and every worker):

| Variable | Default | Meaning |
|---|---|---|
| `HOLO_KAFKA_TOPIC` | `kmf` | topic to read, must match the producer's `-topic` |
| `HOLO_MAP_PARALLELISM` | 1 | map
| `HOLO_FILTER_PARALLELISM` | 1 | filter instances |
| `HOLO_FILTER_KEEP_PCT` | 50 | % o

The KeyBy pipeline reads its topic  `keyby-baseline`).
Its worker parallelism is fixed at 2.

## CloudLab setup (once per experiment)

4 nodes on one LAN:

| Node | IP | Runs |
|---|---|---|
| node0 | 10.10.1.1 | Kafka, coordinator, 2 workers (source + sink), producer |
| node1 | 10.10.1.2 | mapper worker
| node2 | 10.10.1.3 | slow worker (with the delay) |
| node3 | 10.10.1.4 | fast worker (no delay) |

1. **Clone and build on node0:**
   ```bash
   git clone -b chris-work https://github.com/CS-551/Fall26-Team-8.git
   cd ~/Fall26-Team-8/holostream
   make
   go build -o ./bin/batchingProducer ./batchExperiments/mapFilterPipeline/producer
   ```
   
2. **Edit `config.yaml` on node0**:
   - `TaskPlacementPolicy: "custom"
   - `MetricsInterval: 1s`
   - the coordinator addresses (orAPIAddr`,
     `CoordinatorMetricCollectorAddr`) must point to node0, i.e. `10.10.1.1:<port>`
     instead of `localhost'
     
3. **Copy the worker and config to the other nodes:**
   ```bash
   for n in node1 node2 node3; do
     ssh -n $n 'mkdir -p ~/HoloStre
     scp bin/worker $n:~/HoloStream/bin/
     scp config.yaml $n:~/HoloStrea
   done
   ```
   Repeat after every `make` or config change. Check with `md5sum bin/worker` on each node.
   
5. **Start Kafka on node0** (leave
   ```bash
   cd ~ && bash $HOME/Fall26-Team-8loyKafkaNode.sh 10.10.1.1
   ```

## Before every run

```bash
# stop the previous run (node0)
pkill -f "bin/[c]oordinator"; pkill -f "bin/[w]orker"; pkill -f "bin/[b]atchingProducer"; pkill -f
"bin/[b]aselineProducer"
for n in node1 node2 node3; do ssh -n $n 'pkill -f "bin/[w]orker"'; done

# create a fresh topic (replace <TOPIC>)
$HOME/kafka_2.13-3.9.0/bin/kafka-tocalhost:9092 \
  --create --topic <TOPIC> --partitions 1 --config message.timestamp.type=LogAppendTime
```
---

## Experiment A: map-filter, one slow filter (+400µs)

`user/user.go` must return `batching.KafkaMapFilterDataflow()` (the default on this branch).

**Placement** (`scripts/taskPlacement/customPlacement.txt` on node0):
```
kafkaSource: 10.10.1.1
sink: 10.10.1.1
mapper: 10.10.1.2
filter: 10.10.1.3
```

**Run** (topic `kmf-filter400after150_5000`):
```bash
T=kmf-filter400after150_5000
cd ~/Fall26-Team-8/holostream && rm

# coordinator + source/sink workers
(HOLO_KAFKA_TOPIC=$T nohup ./bin/coordinator > coordinator.log 2>&1 < /dev/null &)
(HOLO_KAFKA_TOPIC=$T nohup ./bin/wo 2>&1 < /dev/null &)
(HOLO_KAFKA_TOPIC=$T nohup ./bin/worker 8910 8911 > worker_b.log 2>&1 < /dev/null &)

# mapper (node1), slow filter (node2)
ssh -n node1 "cd ~/HoloStream && rmC=$T nohup ./bin/worker 8900 8901 >worker.log 2>&1 < /dev/null &)"
ssh -n node2 "cd ~/HoloStream && rmC=$T ARTIFICIAL_DELAY=400usARTIFICIAL_DELAY_AFTER=150s nohup ./bin/worker 8900 8901 > worker.log 2>&1 < /dev/null &)"

# check: 4 workers registered, Straggler line on node2
grep -c "New Worker registered" coo
ssh -n node2 "grep Straggler ~/HoloStream/worker.log"

# deploy, then produce 5 min at 5,000/s
./bin/client deploy && grep -A 12 "og
./bin/batchingProducer -rate 5000 -duration 5m -topic $T 2>&1 | tee producer.log
```
---

## Experiment B: map-filter, one slow + one fast filter (+400µs)

**Placement** (one line per filter instance):
```
kafkaSource: 10.10.1.1
sink: 10.10.1.1
mapper: 10.10.1.2
filter: 10.10.1.3
filter: 10.10.1.4
```

**Run** (topic `kmf-hetero400after6`HOLO_FILTER_PARALLELISM=2`,
only node2 gets the delay:
```bash
T=kmf-hetero400after60_5000
P="HOLO_KAFKA_TOPIC=$T HOLO_FILTER_
cd ~/Fall26-Team-8/holostream && rm -rf data

(env $P nohup ./bin/coordinator > coordinator.log 2>&1 < /dev/null &)
(env $P nohup ./bin/worker 8900 890null &)
(env $P nohup ./bin/worker 8910 8911 > worker_b.log 2>&1 < /dev/null &)
ssh -n node1 "cd ~/HoloStream && rmbin/worker 8900 8901 > worker.log2>&1 < /dev/null &)"
ssh -n node2 "cd ~/HoloStream && rmAL_DELAY=400usARTIFICIAL_DELAY_AFTER=60s nohup ./bin/worker 8900 8901 > worker.log 2>&1 < /dev/null &)"
ssh -n node3 "cd ~/HoloStream && rmbin/worker 8900 8901 > worker.log2>&1 < /dev/null &)"

# check: 5 workers; Straggler line on node2 only
grep -c "New Worker registered" coo
ssh -n node2 "grep Straggler ~/HoloStream/worker.log"
ssh -n node3 "grep Straggler ~/Holorint nothing

./bin/client deploy && grep -A 14 "og
./bin/batchingProducer -rate 5000 -duration 3m -topic $T 2>&1 | tee producer.log
```

---

## Experiment C: KeyBy, one slow + one fast (Work in Progress)

**Switch the pipeline first.** Ireturn the KeyBy pipeline:

```go
import (
        "log"

        "github.com/CS-551/HoloStream/api/dataflow"
        "github.com/CS-551/HoloStrechingBenchmarks"
)

func DefaultDataflow() *dataflow.Dataflow {
        log.Println("[Job INFO] run
        return staticBatchingBenchmarks.Keyby_Baseline_Query()
}

```
Then rebuild (`make`) and copy `bintup step 3).

**Placement** (operator names are ``sink`):
```
source: 10.10.1.1
sink: 10.10.1.1
mapper: 10.10.1.2
worker: 10.10.1.3
worker: 10.10.1.4
```

**Run** (topic `keyby-strag400after150_5000`; this pipeline reads `TOPIC`):
```bash
T=keyby-strag400after150_5000
cd ~/Fall26-Team-8/holostream && rm

(TOPIC=$T nohup ./bin/coordinator >null &)
(TOPIC=$T nohup ./bin/worker 8900 8901 > worker_a.log 2>&1 < /dev/null &)
(TOPIC=$T nohup ./bin/worker 8910 8v/null &)
ssh -n node1 "cd ~/HoloStream && rm -rf data && (TOPIC=$T nohup ./bin/worker 8900 8901 > worker.log
2>&1 < /dev/null &)"
ssh -n node2 "cd ~/HoloStream && rm -rf data && (TOPIC=$T ARTIFICIAL_DELAY=400us
ARTIFICIAL_DELAY_AFTER=150s nohup .r.log 2>&1 < /dev/null &)"
ssh -n node3 "cd ~/HoloStream && rm -rf data && (TOPIC=$T nohup ./bin/worker 8900 8901 > worker.log
2>&1 < /dev/null &)"

grep -c "New Worker registered" coo
ssh -n node2 "grep Straggler ~/HoloStream/worker.log"

./bin/client deploy && grep -A 14 "Placement plan" coordinator.log
./bin/baselineProducer -rate 5000 -tee producer.log
```

Switch `user.go` back to `batching.KafkaMapFilterDataflow()` afterwards.

---

## Check a run

Total records per task (works while the run is going, read-only):
```bash
cd ~/Fall26-Team-8/holostream && sqlite3 -readonly data/metricDB/metricCollector.db "
SELECT operator_id, metric_type, pralue) AS INT)) AS total,
       substr(MAX(timestamp), 1, 19) AS last
FROM metrics WHERE metric_type IN (D metric_value > 0
GROUP BY operator_id, metric_type ORDER BY operator_id, metric_type;"
```
The run is complete when the sink's `InputRate` total stops growing and matches what the
pipeline lets through (map-filter: y: 100%).

## Save the results

```bash
R=~/results/<run name>
pkill -f "bin/[c]oordinator"       fore copying the DB
mkdir -p $R
cp -r data/metricDB coordinator.logoducer.log config.yaml \
      scripts/taskPlacement/customPlacement.txt $R/
for n in node1 node2 node3; do scp /worker_$n.log; done
```

## Metrics used

| Metric | Measured where | Meaning |
|---|---|---|
| `BackpressureRate` | `Downstream.PushToBuffer` | fraction of time blocked pushing into a full
output buffer |
| `IdleRate` | supplier (input side) | fraction of time with all input buffers empty |
| `InputRate` / `OutputRate` | task records taken for processing / sentper second |
| `SizeFlushRate` / `TimerFlushRate' / because the 200mstimer fired |
| `Latency.KafkaQueueTime` | Kafka  | time a record waited in Kafka |
| `Latency.ProcessingTime` | task main loop | processing time per batch |
| end-to-end latency | sink log (`[ax per second, from record creationto the sink |
