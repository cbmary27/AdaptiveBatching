#!/usr/bin/env bash
# Team 8: run the taxi benchmark (batchExperiments/taxiPipeline) on one node.
#
#   PHASES="20000:60s,80000:30s,10000:60s" ./scripts/batching/run_taxi.sh
#
# With the batch size controller:
#   HOLO_CONTROLLER=1 HOLO_FILL_LOG=1 PHASES="..." ./scripts/batching/run_taxi.sh
#
# Parallelism per operator: PARSEPAR CLEANPAR METRICSPAR (default 1 each),
# STATSPAR (default 2: keyBy by route over 2 tasks; STATSPAR=1 for the old setup)

set -euo pipefail

cd "$(dirname "$0")/../.."

PHASES=${PHASES:-"10000:60s"}
LABEL=${LABEL:-taxi}

PARSEPAR=${PARSEPAR:-1}
CLEANPAR=${CLEANPAR:-1}
METRICSPAR=${METRICSPAR:-1}
STATSPAR=${STATSPAR:-2}
NW=$((2 + PARSEPAR + CLEANPAR + METRICSPAR + STATSPAR)) # + source and sink

STAMP=$(date +%Y%m%d_%H%M%S)
TOPIC="${TOPIC:-taxi-$STAMP}"
OUT="logs/${LABEL}_$STAMP"

mkdir -p "$OUT" ./bin

nc -z localhost 9092 || {
    echo "Kafka is not running on localhost:9092"
    exit 1
}

make -B build_worker build_coordinator build_client build_taxi_producer

KAFKA_TOPICS=${KAFKA_TOPICS:-"$HOME/kafka_2.13-3.9.0/bin/kafka-topics.sh"}
if command -v kafka-topics.sh >/dev/null 2>&1; then
    KAFKA_TOPICS=kafka-topics.sh
fi
if [[ -x "$KAFKA_TOPICS" ]] || command -v "$KAFKA_TOPICS" >/dev/null 2>&1; then
    "$KAFKA_TOPICS" --bootstrap-server localhost:9092 \
        --create --if-not-exists --topic "$TOPIC" --partitions 1 \
        > "$OUT/topic.log" 2>&1
else
    echo "WARNING: kafka-topics.sh not found; relying on auto-topic creation"
fi

cleanup() {
    # coordinator first: if the workers go first, it logs their broken
    # metric streams as "Error receiving message: ... context canceled"
    pkill -f '[.]\/bin\/coordinator' 2>/dev/null || true
    pkill -f '[.]\/bin\/worker' 2>/dev/null || true
    pkill -f '[.]\/bin\/taxiProducer' 2>/dev/null || true
}
trap cleanup EXIT
cleanup
sleep 1

rm -rf data/metricDB
# Team 8: start with empty state. The pebble state backend keeps its DB in
# data/pebble/ (one per worker port), so without this routeStats would continue
# the counts of the previous run
rm -rf data/pebble

export HOLO_QUERY=taxi
export HOLO_KAFKA_TOPIC="$TOPIC"
export HOLO_PARSE_PARALLELISM="$PARSEPAR"
export HOLO_CLEAN_PARALLELISM="$CLEANPAR"
export HOLO_METRICS_PARALLELISM="$METRICSPAR"
export HOLO_STATS_PARALLELISM="$STATSPAR"

# Record the settings of this run
{
    echo "phases=$PHASES topic=$TOPIC workers=$NW"
    echo "parallelism parse=$PARSEPAR clean=$CLEANPAR tripMetrics=$METRICSPAR stats=$STATSPAR"
    env | grep '^HOLO_' | sort
    grep -E '^(BatchSize|MinBatchSize|MaxBatchSize|BufferSize|PendingBatchTimeoutInterval|StateBackendType):' config.yaml
} > "$OUT/settings.txt"

./bin/coordinator > "$OUT/coordinator.log" 2>&1 &
sleep 2

for i in $(seq 0 $((NW - 1))); do
    ./bin/worker $((8900 + 2 * i)) $((8901 + 2 * i)) > "$OUT/worker_$i.log" 2>&1 &
done

sleep 3
./bin/client deploy | tee "$OUT/client.log"

./bin/taxiProducer -topic "$TOPIC" -phases "$PHASES" > "$OUT/producer.log" 2>&1 &
PRODUCER_PID=$!

echo "Running phases=$PHASES topic=$TOPIC workers=$NW"
echo "Output directory: $OUT"

wait "$PRODUCER_PID"

echo "Producer done; draining for ${DRAIN_SECS:-20}s ..."
sleep "${DRAIN_SECS:-20}"

for p in coordinator worker; do
    pgrep -f "[.]/bin/$p" >/dev/null || echo "NOTE: $p not running at end (check logs)"
done
grep -il "panic\|fatal" "$OUT"/*.log 2>/dev/null | sed "s|^|CRASH/PANIC found in: |" || true

# Team 8: save the framework metrics database of this run (the next run
# deletes data/metricDB)
cp -r data/metricDB "$OUT/" 2>/dev/null || echo "NOTE: no metric DB found"

sed -n 's/.*\[SINK\] //p' "$OUT"/worker_*.log > "$OUT/sink.csv"
echo "Sink lines: $(wc -l < "$OUT/sink.csv") -> $OUT/sink.csv"
