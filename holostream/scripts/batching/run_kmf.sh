#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/../.."

RATE=${1:-3000}; SECS=${2:-120}
MAPPAR=${MAPPAR:-2}; FILTERPAR=${FILTERPAR:-2}
NW=$((2 + MAPPAR + FILTERPAR))     # 1 task per worker: source+maps+filters+sink
STAMP=$(date +%H%M%S)
TOPIC="kmf-$STAMP"                 # fresh topic per run -> no old backlog
OUT="logs/kmf_r${RATE}_$STAMP"
mkdir -p "$OUT"

nc -z localhost 9092 || { echo "Kafka is not running on localhost:9092"; exit 1; }

cleanup() {
  pkill -f ./bin/worker 2>/dev/null || true
  pkill -f ./bin/coordinator 2>/dev/null || true
  pkill -f ./bin/batchingProducer 2>/dev/null || true
}
trap cleanup EXIT
cleanup; sleep 1                   # kill leftovers from earlier runs

export HOLO_QUERY=kafka-map-filter HOLO_KAFKA_TOPIC="$TOPIC"
export HOLO_MAP_PARALLELISM="$MAPPAR" HOLO_FILTER_PARALLELISM="$FILTERPAR"

./bin/coordinator > "$OUT/coordinator.log" 2>&1 &
sleep 2
for i in $(seq 0 $((NW - 1))); do
  ./bin/worker $((8900 + 2 * i)) $((8901 + 2 * i)) > "$OUT/worker_$i.log" 2>&1 &
done
sleep 3

./bin/batchingProducer -rate "$RATE" -duration "${SECS}s" -topic "$TOPIC" \
  > "$OUT/producer.log" 2>&1 &
sleep 3
./bin/client deploy | tee "$OUT/client.log"

echo "running $SECS s at $RATE rec/s -> $OUT"
sleep "$SECS"

sed -n 's/.*\[SINK\] //p' "$OUT"/worker_*.log > "$OUT/sink.csv"
echo "unix_ms,count,total,p50_ms,p99_ms,max_ms (last 5 seconds):"
tail -5 "$OUT/sink.csv"