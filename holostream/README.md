# 1. Instructions to deploy a dataflow


### __1. Define the dataflow__

   Define the streaming query at `user/user.go`. You can start with the example query at `query/examples`.

### __2. Compile__

Compile Coordinator, Worker, Client along with the user-defined query.
```
// cd to root directory of the repo
make
```

### __3. Start Coordinator__

The first step is to start the Coordinator for the system. The Coordinator listening endpoints (i) Control plane addr, (ii) API addr, and (iii) Metric collector addr can be configured in config.yaml file.

```
./bin/coordinator
```

### __4. Start Workers__

Now add Workers to the system. Each Worker can hold 1 task (an instance of the operator), so the total number of Workers added should >= total parallelism of the dataflow. To start each Worker, we need to specify (i) data-plane-port and (ii) state-comm-port as command line parameters.

```
./bin/worker [data-plane-port] [state-comm-port]
```

Each Worker automically register themselves to Coordinator.

### __5. Deploy the dataflow__

To deploy the job, we use Client to request the Coordinator. Since the dataflow is already compiled and embedded within Coordinator and Worker, Client simply notifies the Coordinator to run the job.
```
./bin/client
```
# 2. Running a pipeline on CloudLab (static batching)

* For artificial delay experiments, refer to [`chris-work`](https://github.com/CS-551/Fall26-Team-8/tree/chris-work) branch
   
3. Workload Spikes

## How to run a pipeline on CloudLab

The steps are the same for every pipeline. The few values that differ (placement file, topic variable, producer, number of workers) are in the **Pipeline reference** below; the steps point to it with a **Note**.

Layout used (`small-lan` experiment; check the IPs with `hostname -I` on each node):

| Node | LAN IP | Runs |
|---|---|---|
| node0 | 10.10.1.1 | Kafka, coordinator, source, sink, producer (the source and the sink are two workers on node0) |
| node1 | 10.10.1.2 | the next operator(s) of the pipeline (see the reference) |
| node2 | 10.10.1.3 | the next operator(s) of the pipeline |
| node3 | 10.10.1.4 | the next operator(s) of the pipeline, or not used |

Everything below runs on **node0** unless stated otherwise. Replace `<username>` and `<node0-hostname>` with your own (from CloudLab's List View).

### Pipeline reference

| | Keyby baseline | Kafka map-filter |
|---|---|---|
| Dataflow | source -> mapper -> keyBy -> worker x2 -> sink | kafkaSource -> mapper -> filter -> sink |
| Code | `batchExperiments/staticBatchingBenchmarks/` | `batchExperiments/mapFilterPipeline/` |
| Workers to start (IDs) | 5 (0-4) | 4 (0-3) |
| Other worker nodes | node1, node2, node3 | node1, node2 |
| Topic variable `<TOPIC_VAR>` | `TOPIC` | `HOLO_KAFKA_TOPIC` |
| Producer | `./bin/baselineProducer` | `./bin/batchingProducer` |
| Build the producer | `make` (included) | `go build -o ./bin/batchingProducer ./batchExperiments/mapFilterPipeline/producer` |
| Constant-rate command | `-rate <records/s> -duration 3m -topic <topic>` | `-rate <records/s> -duration 3m -topic <topic> -size 100` |

Placement file lines (`<operator id>: <LAN IP>`):

Keyby baseline:
```bash
printf "source: 10.10.1.1\nsink: 10.10.1.1\nmapper: 10.10.1.2\nworker: 10.10.1.3\nworker: 10.10.1.4\n" > scripts/taskPlacement/customPlacement.txt
```
Kafka map-filter:
```bash
printf "kafkaSource: 10.10.1.1\nmapper: 10.10.1.2\nfilter: 10.10.1.3\nsink: 10.10.1.1\n" > scripts/taskPlacement/customPlacement.txt
```

### 0. Log in (laptop)
```bash
ssh -A -o ServerAliveInterval=60 <username>@<node0-hostname>
```
Open several tabs this way (Kafka, coordinator, worker A, worker B, free terminal).

### 1. Select the pipeline, build and configure (node0, once)
Select the pipeline: `DefaultDataflow()` in `user/user.go` must return its dataflow (map-filter: `batching.KafkaMapFilterDataflow()`; keyby baseline: the constructor in `batchExperiments/staticBatchingBenchmarks/baseline.go`).
```bash
cd ~/Fall26-Team-8
git fetch origin && git reset --hard origin/<branch>      # optional: get the latest code (discards local edits to tracked files)
cd holostream
make
```
> **Note (pipeline-specific):** build the producer from the Pipeline reference if it is not built by `make`.

Configure:
```bash
sed -i "s/^CoordinatorAddr: .*/CoordinatorAddr: 10.10.1.1:8888/" config.yaml
sed -i "s/^CoordinatorAPIAddr: .*/CoordinatorAPIAddr: 10.10.1.1:9999/" config.yaml
sed -i "s/^CoordinatorMetricCollectorAddr: .*/CoordinatorMetricCollectorAddr: 10.10.1.1:8887/" config.yaml
sed -i 's/^TaskPlacementPolicy: .*/TaskPlacementPolicy: "custom"/' config.yaml   -> (Fixing which task runs on which machine)
sed -i 's/^MetricsInterval: .*/MetricsInterval: 1s/' config.yaml
```
Then write the placement file for your pipeline (copy the `printf` line from the **Pipeline reference**).

### 2. Copy the worker and config to the other nodes (node0; again after every `make` or config change)
Other nodes = the **Other worker nodes** row of the Pipeline reference.
```bash
cd ~/Fall26-Team-8/holostream
for n in node1 node2 node3; do ssh $n 'mkdir -p ~/HoloStream/bin'; scp bin/worker $n:~/HoloStream/bin/; scp config.yaml $n:~/HoloStream/; done
```

### 3. Start Kafka (node0, Kafka tab; leave it running)
```bash
cd ~/Fall26-Team-8/holostream
bash scripts/kafka/deployKafkaNode.sh 10.10.1.1
```
The script downloads Kafka 3.9.0 into `holostream/` on the first run. Wait for `Kafka Server started`.

### 4. Create a fresh topic for the run (node0, free terminal) - insert the topic name in <topic>
```bash
KT=$(find ~ -name kafka-topics.sh -path '*bin*' 2>/dev/null | head -1)
$KT --bootstrap-server localhost:9092 --create --topic <topic> --partitions 1 --config message.timestamp.type=LogAppendTime
```

### 5. Start the coordinator (node0, coordinator tab)
```bash
cd ~/Fall26-Team-8/holostream && export <TOPIC_VAR>=<topic> && rm -rf data && ./bin/coordinator 2>&1 | tee coordinator.log
```
The 'tee' command logs the terminal output to a log file. The same is done for the rest of the commands below

> **Note (pipeline-specific):** `<TOPIC_VAR>` is in the Pipeline reference. The map-filter pipeline needs it on the coordinator and on every worker.

### 6. Start the two node0 workers (node0, worker A and worker B tabs) Worker A and B refers to the source and sink
```bash
cd ~/Fall26-Team-8/holostream && export <TOPIC_VAR>=<topic> && ./bin/worker 8900 8901 2>&1 | tee worker_a.log
```
```bash
cd ~/Fall26-Team-8/holostream && export <TOPIC_VAR>=<topic> && ./bin/worker 8910 8911 2>&1 | tee worker_b.log
```

### 7. Start the workers on the other nodes (node0, free terminal)
```bash
for n in node1 node2 node3; do ssh -n $n 'cd ~/HoloStream; rm -rf data; <TOPIC_VAR>=<topic> nohup ./bin/worker 8900 8901 > worker.log 2>&1 < /dev/null &'; done
```
Check that all workers registered (the **Workers to start** row of the Pipeline reference):
```bash
grep -i "worker id" ~/Fall26-Team-8/holostream/coordinator.log
```
> **Note (pipeline-specific):** use only the nodes in the **Other worker nodes** row (map-filter: drop `node3`).

### 8. Deploy and produce (node0, free terminal)
```bash
cd ~/Fall26-Team-8/holostream
./bin/client deploy
grep -A 12 "Placement plan" coordinator.log
<producer> <constant-rate command> 2>&1 | tee producer.log
```

### Next run
Stop everything (`Ctrl+C` in all tabs; on the other nodes `pkill -f "bin/[w]orker"`), then repeat steps 4-8 with a new topic. Kafka can stay running.

### Troubleshooting - some errors that I faced
- **`Connection to node -1 ... could not be established` or `Connection refused ... :9092`**: Kafka is not running. Restart it (step 3).
- **Kafka exits with `CorruptRecordException`**: `pkill -f kafka.Kafka; rm -rf /tmp/kraft-combined-logs`, then step 3 again (old topics are lost).
- **More workers registered than expected**: stop everything (`Ctrl+C` in all tabs, `pkill` on the other nodes) and restart from step 5.
- **Fewer workers registered than expected**: a worker cannot reach `10.10.1.1:8888`; check its `config.yaml` (step 1).
- **Source logs `Unknown topic`**: the topic was not created before deploying (step 4); the source retries once it exists.
- **`panic: too small byte slice` in a worker log**: an operator returned its input record; return a copy instead (`tuple.NewTuple3(in.V1, in.V2, in.V3)` for the 3-field record) and rebuild every node.
