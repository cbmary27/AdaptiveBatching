#!/usr/bin/env bash
# Join benchmark, adapted from run_taxi_mn.sh. Empty NODES means local only.
set -euo pipefail
resolve_ipv4() {
    python3 -c 'import socket,sys; print(socket.gethostbyname(sys.argv[1]))' "$1"
}

cd "$(dirname "$0")/../.."
REPO=$(pwd)

PHASES=${PHASES:-"10000:60s"}
LABEL=${LABEL:-join_mn}
PAYMENT_PHASES=${PAYMENT_PHASES:-$PHASES}
TRIPPAR=${TRIPPAR:-1}
PAYMENTPAR=${PAYMENTPAR:-1}
JOINPAR=${JOINPAR:-2}
RECONCILEPAR=${RECONCILEPAR:-1}
ADAPTIVE=${ADAPTIVE:-0}
[[ "$ADAPTIVE" == 0 || "$ADAPTIVE" == 1 ]] || exit 1
for p in "$TRIPPAR" "$PAYMENTPAR" "$JOINPAR" "$RECONCILEPAR"; do [[ "$p" =~ ^[1-9][0-9]*$ ]] || exit 1; done
NODES=${NODES:-}
STAMP=$(date +%Y%m%d_%H%M%S)_$$
TOPIC="${TOPIC:-join-$STAMP}"
OUT="$REPO/logs/${LABEL}_$STAMP"
RUN="mn_join/${LABEL}_$STAMP" # relative to the home folder on every node

SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

mkdir -p "$OUT" ./bin

if [[ -z "$NODES" ]]; then
    COORD_IP=${COORD_IP:-127.0.0.1}
    bash scripts/kafka/deployKafkaNode.sh local
else
    COORD_IP=${COORD_IP:-$(resolve_ipv4 node0 2>/dev/null || true)}
    [[ -n "$COORD_IP" ]] || { echo 'Cannot resolve node0; set COORD_IP'; exit 1; }
    COORD_IP="$COORD_IP" bash scripts/kafka/deployKafkaNode.sh cloudlab
fi

# Resolve the nodes and check ssh before starting anything
NODE_LIST=($NODES)
NODE_IP=()
node_count=0
for n in ${NODE_LIST[@]+"${NODE_LIST[@]}"}; do
    ip=$(resolve_ipv4 "$n" 2>/dev/null || true)
    [[ -n "$ip" ]] || {
        echo "Cannot resolve $n"
        exit 1
    }
    ssh "${SSH_OPTS[@]}" "$n" true || {
        echo "ssh to $n failed (host key? agent forwarding: ssh -A to node0)"
        exit 1
    }
    NODE_IP[$node_count]=$ip
    node_count=$((node_count + 1))
done

# Placement: one task per worker. kafkaSource and sink here, the rest round robin
TASKS=() # "operator ip"
TASKS+=("tripSource $COORD_IP" "paymentSource $COORD_IP")
next=0
add_tasks() { # operator count
    local i
    for ((i = 0; i < $2; i++)); do
        if [[ ${node_count} == 0 ]]; then
            TASKS+=("$1 $COORD_IP")
        else
            TASKS+=("$1 ${NODE_IP[$((next % node_count))]}")
        fi
        next=$((next + 1))
    done
}
add_tasks validateTrips "$TRIPPAR"
add_tasks validatePayments "$PAYMENTPAR"
add_tasks join "$JOINPAR"
add_tasks reconcile "$RECONCILEPAR"
TASKS+=("sink $COORD_IP")

# Workers per IP
worker_count() {
    local t count=0
    for t in "${TASKS[@]}"; do
        if [[ "${t#* }" == "$1" ]]; then count=$((count + 1)); fi
    done
    echo "$count"
}
node_ip() {
    local j
    for ((j=0; j<node_count; j++)); do
        if [[ "${NODE_LIST[$j]}" == "$1" ]]; then echo "${NODE_IP[$j]}"; return; fi
    done
    return 1
}

make -B build_worker build_coordinator build_client build_join_producer

KAFKA_TOPICS=${KAFKA_TOPICS:-"${KAFKA_HOME:-$HOME/kafka_2.13-3.9.0}/bin/kafka-topics.sh"}
if command -v kafka-topics.sh >/dev/null 2>&1; then
    KAFKA_TOPICS=kafka-topics.sh
fi
if [[ -x "$KAFKA_TOPICS" ]] || command -v "$KAFKA_TOPICS" >/dev/null 2>&1; then
    for side in trips payments; do
        "$KAFKA_TOPICS" --bootstrap-server localhost:9092 --create --if-not-exists --topic "$TOPIC-$side" --partitions 1 --config message.timestamp.type=LogAppendTime >> "$OUT/topic.log" 2>&1
    done
else
    echo "WARNING: kafka-topics.sh not found; relying on auto-topic creation"
fi

# Run folder: binaries, generated config and placement
LOCAL_RUN="$HOME/$RUN"
mkdir -p "$LOCAL_RUN/bin"
cp bin/worker bin/coordinator bin/client bin/joinProducer "$LOCAL_RUN/bin/"
for t in "${TASKS[@]}"; do
    echo "${t% *}: ${t#* }"
done > "$LOCAL_RUN/placement.txt"
sed -E \
    -e "s/^(CoordinatorAddr:[[:space:]]*)[^:]+:/\1$COORD_IP:/" \
    -e "s/^(CoordinatorMetricCollectorAddr:[[:space:]]*)[^:]+:/\1$COORD_IP:/" \
    -e 's/^TaskPlacementPolicy:.*/TaskPlacementPolicy: "custom"/' \
    -e 's|^CustomTaskPlacementFile:.*|CustomTaskPlacementFile: "./placement.txt"|' \
    -e "s/^EnableAdaptiveTimeoutController:.*/EnableAdaptiveTimeoutController: $([[ $ADAPTIVE == 1 ]] && echo true || echo false)/" \
    -e "s/^EnablePendingBatchTimeout:.*/EnablePendingBatchTimeout: true/" \
    config.yaml > "$LOCAL_RUN/config.yaml"
cp "$LOCAL_RUN/placement.txt" "$LOCAL_RUN/config.yaml" "$OUT/"

for n in ${NODE_LIST[@]+"${NODE_LIST[@]}"}; do
    ssh "${SSH_OPTS[@]}" "$n" "mkdir -p ~/$RUN/bin"
    scp -q "${SSH_OPTS[@]}" bin/worker "$n:$RUN/bin/"
    scp -q "${SSH_OPTS[@]}" "$LOCAL_RUN/config.yaml" "$LOCAL_RUN/placement.txt" "$n:$RUN/"
done

# The HOLO_* variables every worker gets
export HOLO_QUERY=join
export HOLO_TRIP_TOPIC="$TOPIC-trips" HOLO_PAYMENT_TOPIC="$TOPIC-payments"
export HOLO_TRIP_PAR="$TRIPPAR" HOLO_PAYMENT_PAR="$PAYMENTPAR" HOLO_JOIN_PAR="$JOINPAR" HOLO_RECONCILE_PAR="$RECONCILEPAR"
export HOLO_JOIN_CHECK=${HOLO_JOIN_CHECK:-0}
# Match count is the smaller of the two deterministic sequence lengths.
export HOLO_EXPECTED_MATCHES=$(python3 - "$PHASES" "$PAYMENT_PHASES" <<'ENDPY'
import sys,re,math
units={'ns':1e-9,'us':1e-6,'µs':1e-6,'ms':.001,'s':1,'m':60,'h':3600}
def count(phases):
    total=0
    for phase in phases.split(','):
        rate,duration=phase.split(':')
        parts=re.findall(r'(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)',duration)
        if ''.join(a+b for a,b in parts)!=duration: raise ValueError(duration)
        total+=math.floor(float(rate)*sum(float(a)*units[b] for a,b in parts)+.5)
    return total
print(min(map(count,sys.argv[1:])))
ENDPY
)
HOLO_ENV=$(env | grep '^HOLO_' | sort | tr '\n' ' ')

cleanup() {
    # coordinator first: if the workers go first, it logs their broken
    # metric streams as "Error receiving message: ... context canceled"
    pkill -x coordinator 2>/dev/null || true
    for n in ${NODE_LIST[@]+"${NODE_LIST[@]}"}; do
        ssh "${SSH_OPTS[@]}" -n "$n" "pkill -x worker" 2>/dev/null || true
    done
    pkill -x worker 2>/dev/null || true
    pkill -x joinProducer 2>/dev/null || true
}
# This benchmark requires exclusive use of the worker/coordinator ports.
if pgrep -x coordinator >/dev/null || pgrep -x worker >/dev/null || pgrep -x joinProducer >/dev/null; then
    echo "Existing local HoloStream processes; stop them before running"; exit 1
fi
for n in ${NODE_LIST[@]+"${NODE_LIST[@]}"}; do
    if ssh "${SSH_OPTS[@]}" "$n" 'pgrep -x worker >/dev/null'; then
        echo "Existing worker on $n; stop it first"; exit 1
    fi
done
trap cleanup EXIT

# Record the settings of this run
{
    echo "phases=$PHASES topic=$TOPIC tasks=${#TASKS[@]}"
    echo "payment_phases=$PAYMENT_PHASES adaptive=$ADAPTIVE expected=$HOLO_EXPECTED_MATCHES"
    echo "parallelism trip=$TRIPPAR payment=$PAYMENTPAR join=$JOINPAR reconcile=$RECONCILEPAR"
    echo "coordinator node0=$COORD_IP"
    for n in ${NODE_LIST[@]+"${NODE_LIST[@]}"}; do echo "node $n=$(node_ip "$n")"; done
    echo "placement:"
    sed 's/^/  /' "$LOCAL_RUN/placement.txt"
    env | grep '^HOLO_' | sort
    grep -E '^(BatchSize|MinBatchSize|MaxBatchSize|BufferSize|PendingBatchTimeoutInterval|StateBackendType|EnableAdaptiveTimeoutController|EnablePendingBatchTimeout):' "$LOCAL_RUN/config.yaml"
    echo "clock offsets (chronyc tracking, 'System time'):"
    echo "  node0: $(chronyc tracking 2>/dev/null | grep 'System time' || echo n/a)"
    for n in ${NODE_LIST[@]+"${NODE_LIST[@]}"}; do
        echo "  $n: $(ssh "${SSH_OPTS[@]}" -n "$n" "chronyc tracking 2>/dev/null | grep 'System time'" || echo n/a)"
    done
} > "$OUT/settings.txt"

cd "$LOCAL_RUN"

./bin/coordinator > "$OUT/coordinator.log" 2>&1 &
sleep 2

# Workers here
for ((i = 0; i < $(worker_count "$COORD_IP"); i++)); do
    ./bin/worker $((8900 + 2 * i)) $((8901 + 2 * i)) > "$OUT/worker_node0_$i.log" 2>&1 &
done

# Workers on the other nodes (nohup in a subshell, so ssh returns at once)
for n in ${NODE_LIST[@]+"${NODE_LIST[@]}"}; do
    ip=$(node_ip "$n")
    for ((i = 0; i < $(worker_count "$ip"); i++)); do
        ssh "${SSH_OPTS[@]}" -n "$n" \
            "cd ~/$RUN && (env $HOLO_ENV nohup ./bin/worker $((8900 + 2 * i)) $((8901 + 2 * i)) > worker_${n}_$i.log 2>&1 < /dev/null &)"
    done
done

sleep 4
./bin/client deploy | tee "$OUT/client.log"

START_NS=$(python3 -c 'import time; print(time.time_ns()+5_000_000_000)')
echo "producer_start_ns=$START_NS" >> "$OUT/settings.txt"
./bin/joinProducer -topic "$HOLO_TRIP_TOPIC" -side trip -phases "$PHASES" -start-ns "$START_NS" > "$OUT/producer_trip.log" 2>&1 &
TRIP_PID=$!
./bin/joinProducer -topic "$HOLO_PAYMENT_TOPIC" -side payment -phases "$PAYMENT_PHASES" -start-ns "$START_NS" > "$OUT/producer_payment.log" 2>&1 &
PAYMENT_PID=$!
echo "Running trip=$PHASES payment=$PAYMENT_PHASES tasks=${#TASKS[@]} on node0 $NODES"
echo "Output directory: $OUT"
status=0
wait "$TRIP_PID" || status=1
wait "$PAYMENT_PID" || status=1
[[ $status == 0 ]] || { echo "Producer failed; inspect $OUT"; exit 1; }

echo "Producer done; draining for ${DRAIN_SECS:-20}s ..."
sleep "${DRAIN_SECS:-20}"

pgrep -x coordinator >/dev/null || echo "NOTE: coordinator not running at end (check logs)"
for n in ${NODE_LIST[@]+"${NODE_LIST[@]}"}; do
    running=$(ssh "${SSH_OPTS[@]}" -n "$n" "pgrep -xc worker" || true)
    expected=$(worker_count "$(node_ip "$n")")
    [[ "$running" == "$expected" ]] || echo "NOTE: $n has ${running:-0} of $expected workers running at end"
done

# Collect the remote worker logs and the metric DB
for n in ${NODE_LIST[@]+"${NODE_LIST[@]}"}; do
    scp -q "${SSH_OPTS[@]}" "$n:$RUN/worker_*.log" "$OUT/" 2>/dev/null || echo "NOTE: no worker logs from $n"
done
python3 - "$OUT" <<'ENDPY'
import sqlite3,sys,pathlib
p=pathlib.Path(sys.argv[1])/"metricDB"; p.mkdir(exist_ok=True)
with sqlite3.connect("data/metricDB/metricCollector.db") as src, sqlite3.connect(p/"metricCollector.db") as dst: src.backup(dst)
ENDPY

grep -il "panic\|fatal" "$OUT"/*.log 2>/dev/null | sed "s|^|CRASH/PANIC found in: |" || true

sed -n 's/.*\[SINK\] //p' "$OUT"/worker_*.log > "$OUT/sink.csv"
echo "Sink lines: $(wc -l < "$OUT/sink.csv") -> $OUT/sink.csv"

sed -n 's/.*\[JOIN_LATENCY\] //p' "$OUT"/worker_*.log > "$OUT/join_latency.csv"
sed -n 's/.*\[CHECK\] //p' "$OUT"/worker_*.log > "$OUT/check.log"
python3 "$REPO/scripts/batching/check_join.py" "$OUT"
