# Taxi trip/location Join benchmark

Replays the same NYC taxi CSV as the Taxi benchmark (`query/taxi/tripData/taxi_trips.csv`). Two producers project each row into trip fields (timestamps, passengers, duration, miles) and location fields (pickup/dropoff coordinates). Each replay gets a unique sequential ID, even when the CSV loops. Each stream parses and cleans its own fields using the Taxi benchmark's validation rules. The existing HoloStream NewJoin matches by replay ID; a mapper computes route, great-circle distance, speed and estimated fare using the Taxi formulas. The sink reports latency and throughput. No controller changes are required.

From holostream, with Go, Java, Python 3 and Kafka available (runner invokes Kafka setup):

```bash
go test ./batchExperiments/joinPipeline
HOLO_JOIN_CHECK=1 PHASES=1000:30s DRAIN_SECS=30 bash scripts/batching/run_join.sh
NODES="node1 node2 node3 node4" PHASES=1000:30s DRAIN_SECS=30 bash scripts/batching/run_join_mn.sh
```

PHASES and LOCATION_PHASES (defaults to PHASES) specify independent per-stream rates and durations. Total offered input is their sum. TRIPPAR and LOCATIONPAR control parsing and filtering parallelism, JOINPAR defaults to 2, RECONCILEPAR defaults to 1. Default 10 workers. Remote runs require SSH access and exclusive worker/coordinator ports. Original config is not changed.

Both streams are projections of the same dataset, not independently collected data. Invalid rows are filtered; expected matches and ID checksum are computed from the CSV and the smaller emitted count. HOLO_JOIN_CHECK=1 tracks duplicate IDs. The checker verifies counts, ID checksum and basic output invariants; it does not independently recompute every metric. Join retains state for duplicate suppression; no window expiry, so state grows with run length.

Results in logs/<label>_<timestamp>_<pid>: producer and worker logs, config, placement, settings, sink.csv (unix_ms, count in interval, cumulative count, p50/p99/max ms since older input), join_latency.csv (unix_ms, p99 since newer input, p99 input timestamp skew, in ms), check.log and metricDB snapshot. Divide interval counts by elapsed seconds for throughput. Compare controllers at identical workload settings; compare pipelines accounting for total input rate and payload sizes.
