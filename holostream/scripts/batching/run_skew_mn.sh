#!/usr/bin/env bash
# Team 8: run the skew benchmark (batchExperiments/skewPipeline) on several
# CloudLab nodes. Run it on node0, where Kafka runs.
#
#   NODES="node1 node2 node3 node4" PHASES="5000:30s,60000:60s:0.8@7,60000:60s" ./scripts/batching/run_skew_mn.sh
#
# With the batch size controller:
#   NODES="..." HOLO_BUSY_CONTROLLER=1 PHASES="..." ./scripts/batching/run_skew_mn.sh
#
# Phases: rate:duration[:share@device], e.g. 60000:60s:0.8@7 = 60000 readings/s,
# 80 % of them from device 7 (the hot device; all its readings go to one
# aggregate task). DEVICES (default 10000) = number of devices (keys).
# Which task a device lands on is decided by the keyBy hash: the [AGG] lines
# in the aggregate workers' logs show each task's record count every 10 s.
#
# Placement: kafkaSource and sink on this node (Kafka is at localhost:9092,
# and the sink uses the same clock as the producer), all parse tasks on the
# first node of NODES, the aggregate tasks round robin over the other nodes,
# so every aggregate task has a node of its own (with the defaults: parse 0
# and 1 on node1, aggregate 0, 1, 2 on node2, node3, node4).
#
# Parallelism: PARSEPAR (default 2), AGGPAR (default 3: keyBy by device)
#
# Each node gets a run folder ~/mn_skew/<label>_<time>/ with the binaries, a
# generated config.yaml (a copy of ./config.yaml with the coordinator address
# and the custom placement set) and the placement file. ./config.yaml itself
# is not changed. The logs of all nodes end up in logs/<label>_<time>/

set -euo pipefail

cd "$(dirname "$0")/../.."
REPO=$(pwd)

PHASES=${PHASES:-"10000:60s"}
LABEL=${LABEL:-skew_mn}
NODES=${NODES:-}
[[ -n "$NODES" ]] || {
    echo "Set NODES, e.g. NODES=\"node1 node2 node3 node4\""
    exit 1
}

PARSEPAR=${PARSEPAR:-2}
AGGPAR=${AGGPAR:-3}
DEVICES=${DEVICES:-10000}

STAMP=$(date +%Y%m%d_%H%M%S)
TOPIC="${TOPIC:-skew-$STAMP}"
OUT="$REPO/logs/${LABEL}_$STAMP"
RUN="mn_skew/${LABEL}_$STAMP" # relative to the home folder on every node

SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

mkdir -p "$OUT" ./bin

nc -z localhost 9092 || {
    echo "Kafka is not running on localhost:9092"
    exit 1
}

# This node's address on the experiment network (the coordinator's address)
COORD_IP=${COORD_IP:-$(getent hosts node0 | awk '{print $1; exit}')}
[[ -n "$COORD_IP" ]] || {
    echo "Cannot resolve node0; set COORD_IP"
    exit 1
}

# Resolve the nodes and check ssh before starting anything
declare -A NODE_IP
NODE_LIST=($NODES)
for n in "${NODE_LIST[@]}"; do
    ip=$(getent hosts "$n" | awk '{print $1; exit}')
    [[ -n "$ip" ]] || {
        echo "Cannot resolve $n"
        exit 1
    }
    ssh "${SSH_OPTS[@]}" "$n" true || {
        echo "ssh to $n failed (host key? agent forwarding: ssh -A to node0)"
        exit 1
    }
    NODE_IP[$n]=$ip
done

# Placement: one task per worker. kafkaSource and sink here, parse on the
# first node, aggregate round robin over the other nodes (over all of them if
# there is only one)
TASKS=() # "operator ip"
TASKS+=("kafkaSource $COORD_IP")
add_tasks() { # operator count node...
    local op=$1 count=$2 i
    shift 2
    local nodes=("$@")
    for ((i = 0; i < count; i++)); do
        local n=${nodes[$((i % ${#nodes[@]}))]}
        TASKS+=("$op ${NODE_IP[$n]}")
    done
}
AGG_NODES=("${NODE_LIST[@]:1}")
((${#AGG_NODES[@]} > 0)) || AGG_NODES=("${NODE_LIST[@]}")
add_tasks parse "$PARSEPAR" "${NODE_LIST[0]}"
add_tasks aggregate "$AGGPAR" "${AGG_NODES[@]}"
TASKS+=("sink $COORD_IP")

# Workers per IP
declare -A WORKERS
for t in "${TASKS[@]}"; do
    ip=${t#* }
    WORKERS[$ip]=$((${WORKERS[$ip]:-0} + 1))
done

make -B build_worker build_coordinator build_client build_skew_producer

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

# Run folder: binaries, generated config and placement
LOCAL_RUN="$HOME/$RUN"
mkdir -p "$LOCAL_RUN/bin"
cp bin/worker bin/coordinator bin/client bin/skewProducer "$LOCAL_RUN/bin/"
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
export HOLO_QUERY=skew
export HOLO_KAFKA_TOPIC="$TOPIC"
export HOLO_PARSE_PARALLELISM="$PARSEPAR"
export HOLO_AGG_PARALLELISM="$AGGPAR"
HOLO_ENV=$(env | grep '^HOLO_' | sort | tr '\n' ' ')

cleanup() {
    # coordinator first: if the workers go first, it logs their broken
    # metric streams as "Error receiving message: ... context canceled"
    pkill -x coordinator 2>/dev/null || true
    for n in "${NODE_LIST[@]}"; do
        ssh "${SSH_OPTS[@]}" -n "$n" "pkill -x worker" 2>/dev/null || true
    done
    pkill -x worker 2>/dev/null || true
    pkill -x skewProducer 2>/dev/null || true
}
trap cleanup EXIT
cleanup
sleep 1

# Record the settings of this run
{
    echo "phases=$PHASES topic=$TOPIC tasks=${#TASKS[@]}"
    echo "parallelism parse=$PARSEPAR aggregate=$AGGPAR devices=$DEVICES"
    echo "coordinator node0=$COORD_IP"
    for n in "${NODE_LIST[@]}"; do echo "node $n=${NODE_IP[$n]}"; done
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
for ((i = 0; i < ${WORKERS[$COORD_IP]:-0}; i++)); do
    ./bin/worker $((8900 + 2 * i)) $((8901 + 2 * i)) > "$OUT/worker_node0_$i.log" 2>&1 &
done

# Workers on the other nodes (nohup in a subshell, so ssh returns at once)
for n in "${NODE_LIST[@]}"; do
    ip=${NODE_IP[$n]}
    for ((i = 0; i < ${WORKERS[$ip]:-0}; i++)); do
        ssh "${SSH_OPTS[@]}" -n "$n" \
            "cd ~/$RUN && (env $HOLO_ENV nohup ./bin/worker $((8900 + 2 * i)) $((8901 + 2 * i)) > worker_${n}_$i.log 2>&1 < /dev/null &)"
    done
done

sleep 4
./bin/client deploy | tee "$OUT/client.log"

./bin/skewProducer -topic "$TOPIC" -phases "$PHASES" \
    -devices "$DEVICES" > "$OUT/producer.log" 2>&1 &
PRODUCER_PID=$!

echo "Running phases=$PHASES topic=$TOPIC tasks=${#TASKS[@]} on node0 + $NODES"
echo "Output directory: $OUT"

wait "$PRODUCER_PID"

echo "Producer done; draining for ${DRAIN_SECS:-20}s ..."
sleep "${DRAIN_SECS:-20}"

pgrep -x coordinator >/dev/null || echo "NOTE: coordinator not running at end (check logs)"
for n in "${NODE_LIST[@]}"; do
    running=$(ssh "${SSH_OPTS[@]}" -n "$n" "pgrep -xc worker" || true)
    expected=${WORKERS[${NODE_IP[$n]}]:-0}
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
