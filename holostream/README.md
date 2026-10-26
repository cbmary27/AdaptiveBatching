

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
# 2. Running the dataflow to test static batching

## How to run the baseline on CloudLab

Layout used (5-node `small-lan` experiment; check the IPs with the command in step 0):

| Node | LAN IP | Runs |
|---|---|---|
| node0 | 10.10.1.1 | Kafka, coordinator, source, sink, producer |
| node1 | 10.10.1.2 | mapper |
| node2 | 10.10.1.3 | worker (instance 1) |
| node3 | 10.10.1.4 | worker (instance 2) |
| node4 | 10.10.1.5 | not used |

Everything below runs on **node0** unless stated otherwise. Replace `<username>` and `<node0-hostname>` with your own (from CloudLab's List View).

### 0. Log in (laptop)
```bash
ssh -A -o ServerAliveInterval=60 <username>@<node0-hostname>
```
Open several tabs this way (Kafka, coordinator, worker A, worker B, free terminal).

### 1. Configure (node0, once)
```bash
cd ~/Fall26-Team-8/holostream
sed -i "s/^CoordinatorAddr: .*/CoordinatorAddr: 10.10.1.1:8888/" config.yaml
sed -i "s/^CoordinatorAPIAddr: .*/CoordinatorAPIAddr: 10.10.1.1:9999/" config.yaml
sed -i "s/^CoordinatorMetricCollectorAddr: .*/CoordinatorMetricCollectorAddr: 10.10.1.1:8887/" config.yaml
sed -i 's/^TaskPlacementPolicy: .*/TaskPlacementPolicy: "custom"/' config.yaml   -> (Fixing which task runs on which machine)
sed -i 's/^MetricsInterval: .*/MetricsInterval: 1s/' config.yaml
printf "source: 10.10.1.1\nsink: 10.10.1.1\nmapper: 10.10.1.2\nworker: 10.10.1.3\nworker: 10.10.1.4\n" > scripts/taskPlacement/customPlacement.txt
```

### 2. Copy the worker and config to node1-3 (node0; again after every `make` or config change)
```bash
cd ~/Fall26-Team-8/holostream
for n in node1 node2 node3; do ssh $n 'mkdir -p ~/HoloStream/bin'; scp bin/worker $n:~/HoloStream/bin/; scp config.yaml $n:~/HoloStream/; done
```

### 3. Start Kafka (node0, Kafka tab; leave it running)
```bash
cd ~
wget https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz     
bash ~/Fall26-Team-8/holostream/scripts/kafka/deployKafkaNode.sh 10.10.1.1
```

### 4. Create a fresh topic for the run (node0, free terminal) - insert the topic name in <topic>
```bash
~/kafka_2.13-3.9.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic <topic> --partitions 1 --config message.timestamp.type=LogAppendTime
```

### 5. Start the coordinator (node0, coordinator tab)
```bash
cd ~/Fall26-Team-8/holostream && rm -rf data && ./bin/coordinator 2>&1 | tee coordinator.log
```
The 'tee' command logs the terminal output to a log file. The same is done for the rest of the commands below

### 6. Start the two node0 workers (node0, worker A and worker B tabs) Worker A and B refers to the source and sink
```bash
cd ~/Fall26-Team-8/holostream && export TOPIC=<topic> && ./bin/worker 8900 8901 2>&1 | tee worker_a.log
```
```bash
cd ~/Fall26-Team-8/holostream && export TOPIC=<topic> && ./bin/worker 8910 8911 2>&1 | tee worker_b.log
```

### 7. Start the workers on node1-3 (node0, free terminal)
```bash
for n in node1 node2 node3; do ssh -n $n 'cd ~/HoloStream; rm -rf data; TOPIC=<topic> nohup ./bin/worker 8900 8901 > worker.log 2>&1 < /dev/null &'; done
```
Check that exactly 5 workers registered (IDs 0-4):
```bash
grep -i "worker id" ~/Fall26-Team-8/holostream/coordinator.log
```

### 8. Deploy and produce (node0, free terminal)
```bash
cd ~/Fall26-Team-8/holostream
./bin/client deploy
grep -A 12 "Placement plan" coordinator.log
./bin/baselineProducer -rate <records/s> -duration 3m -topic <topic>
```
Insert the input rate in <records/s> and the topic in <topic>

### 9. Stop and save (node0)
Wait until the sink total stops increasing, then press `Ctrl+C` in the coordinator tab (this also stops the workers), and:
```bash
for n in node1 node2 node3; do ssh $n 'pkill -f "bin/[w]orker"'; done
cd ~/Fall26-Team-8/holostream
mkdir -p ~/results/<run-name> && cp -r data/metricDB worker_a.log worker_b.log coordinator.log ~/results/<run-name>/
```
Download to your laptop:
```bash
scp -r <username>@<node0-hostname>:~/results/<run-name> .
```
Open `metricDB/metricCollector.db` in DB Browser for SQLite.

### Next run
Repeat steps 5-11 with a new topic and run name. Kafka can stay running.

### Troubleshooting - some errors that I faced
- **`Connection to node -1 ... could not be established`**: Kafka is not running. Restart it (step 4).
- **Kafka exits with `CorruptRecordException`**: `pkill -f kafka.Kafka; rm -rf /tmp/kraft-combined-logs`, then step 4 again (old topics are lost).
- **More than 5 workers registered**: stop everything (`Ctrl+C` in all tabs, `pkill` on node1-3) and restart from step 6.
