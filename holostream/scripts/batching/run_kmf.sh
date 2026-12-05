#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

RATE=${1:-3000}
SECS=${2:-120}
WORKLOAD=${WORKLOAD:-constant}

MAPPAR=${MAPPAR:-1}
FILTERPAR=${FILTERPAR:-1}

INITIAL_RATE=${INITIAL_RATE:-4000}
INITIAL_SECS=${INITIAL_SECS:-180}
SPIKE_RATE=${SPIKE_RATE:-12000}
SPIKE_SECS=${SPIKE_SECS:-35}
RECOVERY_RATE=${RECOVERY_RATE:-3000}
RECOVERY_SECS=${RECOVERY_SECS:-85}

SIZE=${SIZE:-100}
NW=$((2 + MAPPAR + FILTERPAR))

STAMP=$(date +%Y%m%d_%H%M%S)
TOPIC="${TOPIC:-kmf-$STAMP}"
OUT="logs/kmf_${WORKLOAD}_$STAMP"

mkdir -p "$OUT" ./bin

date +%s.%N > "$OUT/producer_start.txt"
if [[ "$WORKLOAD" == "spike" ]]; then
    PHASE_TOTAL=$((INITIAL_SECS + SPIKE_SECS + RECOVERY_SECS))

    if [[ "$PHASE_TOTAL" -ne "$SECS" ]]; then
        echo "Spike phases total ${PHASE_TOTAL}s, run duration is ${SECS}s" >&2
        exit 1
    fi
elif [[ "$WORKLOAD" != "constant" ]]; then
    echo "WORKLOAD must be constant or spike" >&2
    exit 1
fi

# Check that Kafka is reachable.
nc -z localhost 9092 || {
    echo "Kafka is not running on localhost:9092"
    exit 1
}

# These targets must exist in your project's Makefile.
make -B build_worker build_coordinator build_client build_mapfilter_producer

# Create a unique topic for this run.
KAFKA_TOPICS=${KAFKA_TOPICS:-"$HOME/kafka_2.13-3.9.0/bin/kafka-topics.sh"}

if command -v kafka-topics.sh >/dev/null 2>&1; then
    kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --create --if-not-exists \
        --topic "$TOPIC" \
        --partitions 1 \
        > "$OUT/topic.log" 2>&1
elif [[ -x "$KAFKA_TOPICS" ]]; then
    "$KAFKA_TOPICS" \
        --bootstrap-server localhost:9092 \
        --create --if-not-exists \
        --topic "$TOPIC" \
        --partitions 1 \
        > "$OUT/topic.log" 2>&1
else
    echo "WARNING: kafka-topics.sh not found; relying on auto-topic creation"
fi

cleanup() {
    # coordinator first: if the workers go first, it logs their broken
    # metric streams as "Error receiving message: ... context canceled"
    pkill -f '[.]\/bin\/coordinator' 2>/dev/null || true
    pkill -f '[.]\/bin\/worker' 2>/dev/null || true
    pkill -f '[.]\/bin\/batchingProducer' 2>/dev/null || true
}

trap cleanup EXIT

cleanup
sleep 1

# Use a fresh metrics database for this experiment.
rm -rf data/metricDB

export HOLO_QUERY=kafka-map-filter
export HOLO_KAFKA_TOPIC="$TOPIC"
export HOLO_MAP_PARALLELISM="$MAPPAR"
export HOLO_FILTER_PARALLELISM="$FILTERPAR"

./bin/coordinator > "$OUT/coordinator.log" 2>&1 &
sleep 2

for i in $(seq 0 $((NW - 1))); do
    ./bin/worker \
        $((8900 + 2 * i)) \
        $((8901 + 2 * i)) \
        > "$OUT/worker_$i.log" 2>&1 &
done

sleep 3
./bin/client deploy | tee "$OUT/client.log"

if [[ "$WORKLOAD" == "spike" ]]; then
    ./bin/batchingProducer \
        -workload spike \
        -duration "${SECS}s" \
        -topic "$TOPIC" \
        -size "$SIZE" \
        -initial-rate "$INITIAL_RATE" \
        -initial-duration "${INITIAL_SECS}s" \
        -spike-rate "$SPIKE_RATE" \
        -spike-duration "${SPIKE_SECS}s" \
        -recovery-rate "$RECOVERY_RATE" \
        -recovery-duration "${RECOVERY_SECS}s" \
        > "$OUT/producer.log" 2>&1 &
else
    ./bin/batchingProducer \
        -workload constant \
        -rate "$RATE" \
        -duration "${SECS}s" \
        -topic "$TOPIC" \
        -size "$SIZE" \
        > "$OUT/producer.log" 2>&1 &
fi

PRODUCER_PID=$!

echo "Running workload=$WORKLOAD duration=${SECS}s topic=$TOPIC"
echo "Output directory: $OUT"

wait "$PRODUCER_PID"

# Let the backlog drain so the recovery phase is fully recorded.
echo "Producer done; draining for ${DRAIN_SECS:-20}s ..."
sleep "${DRAIN_SECS:-20}"

# Health check: if any of these died mid-run, the graphs will be truncated.
for p in coordinator worker batchingProducer; do
    pgrep -f "[.]/bin/$p" >/dev/null || echo "NOTE: $p not running at end (check logs)"
done
grep -il "panic\|fatal" "$OUT"/*.log 2>/dev/null | sed "s|^|CRASH/PANIC found in: |" || true

# Extract Sink latency records from worker logs.
sed -n 's/.*\[SINK\] //p' "$OUT"/worker_*.log > "$OUT/sink.csv"

# Save the framework metrics database.
if [[ -f data/metricDB/metricCollector.db ]]; then
    cp data/metricDB/metricCollector.db "$OUT/metricCollector.db"
else
    echo "WARNING: metrics database not found" | tee "$OUT/metrics-warning.txt"
fi

python3 scripts/batching/plot_kmf.py "$OUT" "$OUT/kmf_${WORKLOAD}.png" \
    --initial "$INITIAL_SECS" --spike "$SPIKE_SECS" --total "$SECS" \
    --initial-rate "$INITIAL_RATE" --spike-rate "$SPIKE_RATE" --recovery-rate "$RECOVERY_RATE"
echo "Graph: $OUT/kmf_${WORKLOAD}.png"