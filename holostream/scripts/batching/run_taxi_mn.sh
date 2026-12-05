#!/usr/bin/env bash
# Team 8: run the taxi benchmark (batchExperiments/taxiPipeline) on several
# CloudLab nodes. Run it on node0, where Kafka runs.
#
#   NODES="node1 node2 node3 node4" PHASES="20000:60s,80000:30s" ./scripts/batching/run_taxi_mn.sh
#
# With the batch size controller:
#   NODES="..." HOLO_CONTROLLER=1 HOLO_FILL_LOG=1 PHASES="..." ./scripts/batching/run_taxi_mn.sh
#
# Placement: kafkaSource and sink on this node (Kafka is at localhost:9092,
# and the sink uses the same clock as the producer), the other operators
# round robin over NODES, so every hop crosses the network (with the defaults:
# parse, clean, tripMetrics, routeStats task 0 on node1-node4, routeStats
# task 1 on node1).
#
# Parallelism per operator: PARSEPAR CLEANPAR METRICSPAR (default 1 each),
# STATSPAR (default 2: keyBy by route over 2 tasks; STATSPAR=1 for the old setup)
#
# Each node gets a run folder ~/mn_taxi/<label>_<time>/ with the binaries, a
# generated config.yaml (a copy of ./config.yaml with the coordinator address
# and the custom placement set) and the placement file. ./config.yaml itself
# is not changed. The logs of all nodes end up in logs/<label>_<time>/

set -euo pipefail
resolve_ipv4() {
    python3 -c 'import socket,sys; print(socket.gethostbyname(sys.argv[1]))' "$1"
}

cd "$(dirname "$0")/../.."
REPO=$(pwd)

PHASES=${PHASES:-"10000:60s"}
LABEL=${LABEL:-taxi_mn}
NODES=${NODES:-}
[[ -n "$NODES" ]] || {
    echo "Set NODES, e.g. NODES=\"node1 node2 node3 node4\""
    exit 1
}

PARSEPAR=${PARSEPAR:-1}
CLEANPAR=${CLEANPAR:-1}
METRICSPAR=${METRICSPAR:-1}
STATSPAR=${STATSPAR:-2}

STAMP=$(date +%Y%m%d_%H%M%S)
TOPIC="${TOPIC:-taxi-$STAMP}"
OUT="$REPO/logs/${LABEL}_$STAMP"
RUN="mn_taxi/${LABEL}_$STAMP" # relative to the home folder on every node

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
TASKS+=("kafkaSource $COORD_IP")
next=0
add_tasks() { # operator count
    local i
    for ((i = 0; i < $2; i++)); do
        TASKS+=("$1 ${NODE_IP[$((next % node_count))]}")
        next=$((next + 1))
    done
}
add_tasks parse "$PARSEPAR"
add_tasks clean "$CLEANPAR"
add_tasks tripMetrics "$METRICSPAR"
add_tasks routeStats "$STATSPAR"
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

make -B build_worker build_coordinator build_client build_taxi_producer

KAFKA_TOPICS=${KAFKA_TOPICS:-"${KAFKA_HOME:-$HOME/kafka_2.13-3.9.0}/bin/kafka-topics.sh"}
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

# Run folder: binaries, generated config and placement
LOCAL_RUN="$HOME/$RUN"
mkdir -p "$LOCAL_RUN/bin"
cp bin/worker bin/coordinator bin/client bin/taxiProducer "$LOCAL_RUN/bin/"
for t in "${TASKS[@]}"; do
    echo "${t% *}: ${t#* }"
done > "$LOCAL_RUN/placement.txt"
sed -E \
    -e "s/^(CoordinatorAddr:[[:space:]]*)[^:]+:/\1$COORD_IP:/" \
    -e "s/^(CoordinatorMetricCollectorAddr:[[:space:]]*)[^:]+:/\1$COORD_IP:/" \
    -e 's/^TaskPlacementPolicy:.*/TaskPlacementPolicy: "custom"/' \
    -e 's|^CustomTaskPlacementFile:.*|CustomTaskPlacementFile: "./placement.txt"|' \
    config.yaml > "$LOCAL_RUN/config.yaml"
cp "$LOCAL_RUN/placement.txt" "$LOCAL_RUN/config.yaml" "$OUT/"

for n in "${NODE_LIST[@]}"; do
    ssh "${SSH_OPTS[@]}" "$n" "mkdir -p ~/$RUN/bin"
    scp -q "${SSH_OPTS[@]}" bin/worker "$n:$RUN/bin/"
    scp -q "${SSH_OPTS[@]}" "$LOCAL_RUN/config.yaml" "$LOCAL_RUN/placement.txt" "$n:$RUN/"
done

# The HOLO_* variables every worker gets
export HOLO_QUERY=taxi
export HOLO_KAFKA_TOPIC="$TOPIC"
export HOLO_PARSE_PARALLELISM="$PARSEPAR"
export HOLO_CLEAN_PARALLELISM="$CLEANPAR"
export HOLO_METRICS_PARALLELISM="$METRICSPAR"
export HOLO_STATS_PARALLELISM="$STATSPAR"
HOLO_ENV=$(env | grep '^HOLO_' | sort | tr '\n' ' ')

cleanup() {
    # coordinator first: if the workers go first, it logs their broken
    # metric streams as "Error receiving message: ... context canceled"
    pkill -x coordinator 2>/dev/null || true
    for n in "${NODE_LIST[@]}"; do
        ssh "${SSH_OPTS[@]}" -n "$n" "pkill -x worker" 2>/dev/null || true
    done
    pkill -x worker 2>/dev/null || true
    pkill -x taxiProducer 2>/dev/null || true
}
trap cleanup EXIT
cleanup
sleep 1

# Record the settings of this run
{
    echo "phases=$PHASES topic=$TOPIC tasks=${#TASKS[@]}"
    echo "parallelism parse=$PARSEPAR clean=$CLEANPAR tripMetrics=$METRICSPAR stats=$STATSPAR"
    echo "coordinator node0=$COORD_IP"
    for n in "${NODE_LIST[@]}"; do echo "node $n=$(node_ip "$n")"; done
    echo "placement:"
    sed 's/^/  /' "$LOCAL_RUN/placement.txt"
    env | grep '^HOLO_' | sort
    grep -E '^(BatchSize|MinBatchSize|MaxBatchSize|BufferSize|PendingBatchTimeoutInterval|StateBackendType):' config.yaml
    echo "clock offsets (chronyc tracking, 'System time'):"
    echo "  node0: $(chronyc tracking 2>/dev/null | grep 'System time' || echo n/a)"
    for n in "${NODE_LIST[@]}"; do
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
for n in "${NODE_LIST[@]}"; do
    ip=$(node_ip "$n")
    for ((i = 0; i < $(worker_count "$ip"); i++)); do
        ssh "${SSH_OPTS[@]}" -n "$n" \
            "cd ~/$RUN && (env $HOLO_ENV nohup ./bin/worker $((8900 + 2 * i)) $((8901 + 2 * i)) > worker_${n}_$i.log 2>&1 < /dev/null &)"
    done
done

sleep 4
./bin/client deploy | tee "$OUT/client.log"

./bin/taxiProducer -topic "$TOPIC" -phases "$PHASES" \
    -file "$REPO/query/taxi/tripData/taxi_trips.csv" > "$OUT/producer.log" 2>&1 &
PRODUCER_PID=$!

echo "Running phases=$PHASES topic=$TOPIC tasks=${#TASKS[@]} on node0 + $NODES"
echo "Output directory: $OUT"

wait "$PRODUCER_PID"

echo "Producer done; draining for ${DRAIN_SECS:-20}s ..."
sleep "${DRAIN_SECS:-20}"

pgrep -x coordinator >/dev/null || echo "NOTE: coordinator not running at end (check logs)"
for n in "${NODE_LIST[@]}"; do
    running=$(ssh "${SSH_OPTS[@]}" -n "$n" "pgrep -xc worker" || true)
    expected=$(worker_count "$(node_ip "$n")")
    [[ "$running" == "$expected" ]] || echo "NOTE: $n has ${running:-0} of $expected workers running at end"
done

# Collect the remote worker logs and the metric DB
for n in "${NODE_LIST[@]}"; do
    scp -q "${SSH_OPTS[@]}" "$n:$RUN/worker_*.log" "$OUT/" 2>/dev/null || echo "NOTE: no worker logs from $n"
done
cp -r data/metricDB "$OUT/" 2>/dev/null || true

grep -il "panic\|fatal" "$OUT"/*.log 2>/dev/null | sed "s|^|CRASH/PANIC found in: |" || true

sed -n 's/.*\[SINK\] //p' "$OUT"/worker_*.log > "$OUT/sink.csv"
echo "Sink lines: $(wc -l < "$OUT/sink.csv") -> $OUT/sink.csv"
