# Experiment 3: Workload Spike (Kafka map-filter, static batching)

Static-batching baseline under a sudden load spike. The offered load goes
4,000 → 12,000 → 3,000 records/s over 300 s.

## Pipeline

`kafkaSource → mapper → filter → sink` (parallelism 1 each, shared Kafka topic).
The mapper does CPU-bound simulated work. The filter keeps about 50% of records,
so sink input rate is about half of source output rate.

## Workload phases

| Phase    | Time      | Offered load |
| -------- | --------- | ------------ |
| Baseline | 0–180 s   | 4,000 rec/s  |
| Spike    | 180–215 s | 12,000 rec/s |
| Recovery | 215–300 s | 3,000 rec/s  |

## How to run (single machine)

Prerequisites: Go, Python 3 (`pip3 install pandas matplotlib`), `nc`, and Kafka
running on `localhost:9092`.

```bash
cd holostream
# Single machine: use random placement (custom placement needs the CloudLab IPs)
sed -i '' 's/^TaskPlacementPolicy:.*/TaskPlacementPolicy: "random"/' config.yaml   # macOS; drop '' on Linux
export KAFKA_TOPICS=/path/to/kafka/bin/kafka-topics.sh   # only if Kafka is not in ~/kafka_2.13-3.9.0
chmod +x scripts/batching/*.sh
./scripts/batching/run_kmf_spike.sh
```

`run_kmf_spike.sh` sets the spike parameters and calls `run_kmf.sh`, which builds
the binaries, starts the coordinator and 4 workers, deploys the job, runs the
producer for 300 s, waits 20 s for the backlog to drain, and plots the result.
Total time is about 5.5 minutes. Do not press Ctrl+C, or the data is cut short.

## Output

Written to `logs/kmf_spike_<timestamp>/`:

| File                                              | Contents                                                                   |
| ------------------------------------------------- | -------------------------------------------------------------------------- |
| `kmf_spike.png`                                   | Final graph                                                                |
| `metricCollector.db`                              | Framework metrics (idle rate, backpressure, queue time, input/output rate) |
| `sink.csv`                                        | End-to-end latency (p50/p99) from the sink                                 |
| `producer_start.txt`                              | Producer start time (the plot's time reference)                            |
| `coordinator.log`, `worker_*.log`, `producer.log` | Raw logs                                                                   |

Replot without rerunning:

```bash
python3 scripts/batching/plot_kmf.py logs/kmf_spike_<timestamp> logs/kmf_spike_<timestamp>/kmf_spike.png
```

## Results (static batching, single run on a laptop)

-  During the spike the mapper goes from about 47% to 100% busy; the filter (about 30%) and sink (about 10%) have spare capacity, so the mapper is the bottleneck.
-  Source backpressure rises to about 0.9; mapper and filter backpressure stay near 0.
-  Mapper input queue wait rises to about 570 ms; the filter's stays near 0.
-  End-to-end latency rises about 40×, from about 0.2 s (p50) to about 7 s, and keeps climbing for as long as the overload lasts. p50 and p99 move together.
-  Throughput is capped at about 10k rec/s against 12k offered.
-  Latency returns to baseline within seconds after the load drops to 3k rec/s.

## Troubleshooting

-  **Deploy fails with `EOF` and the coordinator log says "no worker registered on this IP":** `TaskPlacementPolicy` is `custom` with CloudLab IPs. Set it to `random` on a single machine.
-  **A worker log contains `panic: too small byte slice`:** the mapper must return a copy of its input record, not the input pointer (the input record comes from a reused pool). See the mapper in `Kafkamapfilter.go`.
-  **The graph's time axis is shifted or has a startup blip:** `plot_kmf.py` takes t=0 from the first record at the sink and drops the first 5 s.
-  **Run output is missing or the coordinator died:** check `coordinator.log` and the `NOTE:` / `CRASH/PANIC` lines the script prints at the end.
