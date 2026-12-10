#!/usr/bin/env bash
# Team 8: ONE benchmark run (coordinator + workers + deploy + producer), local
# or on several CloudLab nodes. bench.py calls this for every run; you do not
# normally call it yourself (use `bench.py once` for a single exploratory run).
#
# bench.py prepares the run folder OUT (config.yaml, and placement.txt for
# multi-node runs) and sets:
#
#   OUT            run folder (absolute). Coordinator and local workers run
#                  in it, so data/ (metric DB, pebble state) is per run
#   BIN_DIR        folder with worker, coordinator, client, benchProducer
#   PHASES         producer load phases "rate:duration,..."
#   TOPIC          fresh Kafka topic of this run
#   PRODUCER_ARGS  payload flags of bin/benchProducer
#   WORKER_HOSTS   "local:N" or "local:2 node1:2 node2:1" (local = this node)
#   HOLO_*         passed to every worker (pipeline, parallelism, policy)
#   DRAIN_MAX      most seconds to wait after the producer for the sink to go
#                  quiet (default 60)
#   DELETE_TOPIC   1 (default) deletes the run's topic at the end
#   PRIME_PHASES   load sent before the real one, to wait for the Kafka
#                  source to be ready (default 200:2s, see "priming" below)
#
# While the producer runs, `touch $OUT/STOP` stops it early (bench.py does
# this when a capacity step fails, so overloaded steps do not waste time).
# At the end $OUT/status holds "ok" or "failed: <reason>".

set -uo pipefail

: "${OUT:?}" "${BIN_DIR:?}" "${PHASES:?}" "${TOPIC:?}" "${WORKER_HOSTS:?}"
PRODUCER_ARGS=${PRODUCER_ARGS:-}
DRAIN_MAX=${DRAIN_MAX:-60}
DELETE_TOPIC=${DELETE_TOPIC:-1}
SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)
REMOTE_ROOT=holobench # under the home folder of every remote node
RUN_ID=$(basename "$(dirname "$OUT")")_$(basename "$OUT")

RUNNER_DIR=$(cd "$(dirname "$0")" && pwd)
cd "$OUT" || exit 1
rm -f status STOP

fail() {
    echo "failed: $*" > "$OUT/status"
    echo "RUN FAILED: $*" >&2
    exit 1
}

# --- hosts -------------------------------------------------------------------
REMOTE=()
LOCAL_WORKERS=0
for hw in $WORKER_HOSTS; do
    h=${hw%%:*}
    n=${hw##*:}
    if [[ "$h" == local ]]; then LOCAL_WORKERS=$n; else REMOTE+=("$hw"); fi
done

# --- Kafka topic -------------------------------------------------------------
nc -z localhost 9092 || fail "Kafka is not running on localhost:9092"
KAFKA_TOPICS=${KAFKA_TOPICS:-}
if [[ -z "$KAFKA_TOPICS" ]]; then
    if command -v kafka-topics.sh > /dev/null 2>&1; then
        KAFKA_TOPICS=kafka-topics.sh
    else
        KAFKA_TOPICS="$HOME/kafka_2.13-3.9.0/bin/kafka-topics.sh"
    fi
fi
TOPICS=("$TOPIC")
PRODUCER=("$BIN_DIR/benchProducer")
if [[ ${HOLO_QUERY:-} == join ]]; then
    export HOLO_TRIP_TOPIC="$TOPIC-trip" HOLO_LOCATION_TOPIC="$TOPIC-location"
    TOPICS=("$HOLO_TRIP_TOPIC" "$HOLO_LOCATION_TOPIC")
    PRODUCER=(python3 "$RUNNER_DIR/join_adapter.py")
fi
if command -v "$KAFKA_TOPICS" > /dev/null 2>&1; then
    for t in "${TOPICS[@]}"; do
        "$KAFKA_TOPICS" --bootstrap-server localhost:9092 --create --if-not-exists --topic "$t" --partitions 1 >> topic.log 2>&1 || fail "topic creation failed"
    done
else
    echo "WARNING: kafka-topics.sh not found (set KAFKA_TOPICS); relying on auto-topic creation" | tee topic.log
    KAFKA_TOPICS=""
fi

# --- cleanup -----------------------------------------------------------------
stop_all() {
    # coordinator first: if the workers go first, it logs their broken
    # metric streams as "Error receiving message: ... context canceled"
    pkill -x coordinator 2> /dev/null
    pkill -x benchProducer 2> /dev/null
    pkill -x joinProducer 2> /dev/null
    for hw in "${REMOTE[@]}"; do
        ssh "${SSH_OPTS[@]}" -n "${hw%%:*}" "pkill -x worker" 2> /dev/null
    done
    pkill -x worker 2> /dev/null
    return 0
}
trap stop_all EXIT
stop_all
sleep 1

# Every benchmark pipeline reads its Kafka topic from HOLO_KAFKA_TOPIC
export HOLO_KAFKA_TOPIC="$TOPIC"
HOLO_ENV=$(env | grep '^HOLO_' | sort | tr '\n' ' ')

# --- remote nodes: copy worker binary (only if changed) + config --------------
LOCAL_SUM=$(md5sum "$BIN_DIR/worker" | cut -d' ' -f1)
for hw in "${REMOTE[@]}"; do
    h=${hw%%:*}
    ssh "${SSH_OPTS[@]}" -n "$h" "mkdir -p ~/$REMOTE_ROOT/bin ~/$REMOTE_ROOT/$RUN_ID" || fail "ssh to $h failed"
    rsum=$(ssh "${SSH_OPTS[@]}" -n "$h" "md5sum ~/$REMOTE_ROOT/bin/worker 2>/dev/null | cut -d' ' -f1")
    if [[ "$rsum" != "$LOCAL_SUM" ]]; then
        scp -q "${SSH_OPTS[@]}" "$BIN_DIR/worker" "$h:$REMOTE_ROOT/bin/worker" || fail "scp worker to $h failed"
    fi
    scp -q "${SSH_OPTS[@]}" config.yaml "$h:$REMOTE_ROOT/$RUN_ID/" || fail "scp config to $h failed"
    [[ -f placement.txt ]] && scp -q "${SSH_OPTS[@]}" placement.txt "$h:$REMOTE_ROOT/$RUN_ID/"
done

# --- start -------------------------------------------------------------------
"$BIN_DIR/coordinator" > coordinator.log 2>&1 &
sleep 2

for ((i = 0; i < LOCAL_WORKERS; i++)); do
    "$BIN_DIR/worker" $((8900 + 2 * i)) $((8901 + 2 * i)) > "worker_local_$i.log" 2>&1 &
done
for hw in "${REMOTE[@]}"; do
    h=${hw%%:*}
    n=${hw##*:}
    for ((i = 0; i < n; i++)); do
        # nohup in a subshell, so ssh returns at once
        ssh "${SSH_OPTS[@]}" -n "$h" \
            "cd ~/$REMOTE_ROOT/$RUN_ID && (env $HOLO_ENV nohup ~/$REMOTE_ROOT/bin/worker $((8900 + 2 * i)) $((8901 + 2 * i)) > worker_${h}_$i.log 2>&1 < /dev/null &)"
    done
done

sleep 4
"$BIN_DIR/client" deploy > client.log 2>&1
# wait until the coordinator says the job runs (at most 30 s)
for _ in $(seq 30); do
    grep -q "All tasks deployed and running" coordinator.log 2> /dev/null && break
    sleep 1
done
grep -q "All tasks deployed and running" coordinator.log || fail "job not deployed (see coordinator.log, client.log)"

# --- priming -----------------------------------------------------------------
# The Kafka source needs from 2 to 20+ s to join its consumer group on a fresh
# topic. Records sent before that pile up and look like a huge latency spike.
# So send a few records first and wait until the first one reaches the sink;
# only then start the real load. The primed records are older than the first
# phase, so the analysis (which uses the phase times) never counts them.
sink_lines() { cat worker_local_*.log 2> /dev/null | grep -c '\[SINK\]'; }
# shellcheck disable=SC2086
"${PRODUCER[@]}" -topic "$TOPIC" -phases "${PRIME_PHASES:-200:2s}" $PRODUCER_ARGS > prime.log 2>&1 ||
    fail "priming producer failed (see prime.log)"
for ((s = 0; s < ${PRIME_WAIT:-120}; s++)); do
    [[ $(sink_lines) -gt 0 ]] && break
    sleep 1
done
[[ $(sink_lines) -gt 0 ]] || fail "no record reached the sink within ${PRIME_WAIT:-120}s of priming"
echo "sink ready after ${s}s" >> prime.log
sleep 2

# --- producer ----------------------------------------------------------------
# shellcheck disable=SC2086 # PRODUCER_ARGS is a list of flags
"${PRODUCER[@]}" -topic "$TOPIC" -phases "$PHASES" $PRODUCER_ARGS > producer.log 2>&1 &
PRODUCER_PID=$!
STOPPED_EARLY=0
while kill -0 "$PRODUCER_PID" 2> /dev/null; do
    if [[ -f STOP ]]; then
        kill "$PRODUCER_PID" 2> /dev/null
        STOPPED_EARLY=1
        break
    fi
    sleep 1
done
wait "$PRODUCER_PID" 2> /dev/null
PRODUCER_RC=$?

# --- drain: wait until the sink has been quiet for 3 s ------------------------
if [[ $STOPPED_EARLY == 0 ]]; then
    last=$(sink_lines)
    quiet=0
    for ((s = 0; s < DRAIN_MAX && quiet < 3; s++)); do
        sleep 1
        now=$(sink_lines)
        if [[ "$now" == "$last" ]]; then quiet=$((quiet + 1)); else quiet=0; fi
        last=$now
    done
fi

# --- health checks (before stopping everything) -------------------------------
NOTES=()
[[ $PRODUCER_RC == 0 || $STOPPED_EARLY == 1 ]] || NOTES+=("producer exit $PRODUCER_RC")
pgrep -x coordinator > /dev/null || NOTES+=("coordinator died")
running=$(pgrep -xc worker || true)
[[ "${running:-0}" == "$LOCAL_WORKERS" ]] || NOTES+=("local workers running at end: ${running:-0}/$LOCAL_WORKERS")
for hw in "${REMOTE[@]}"; do
    h=${hw%%:*}
    n=${hw##*:}
    r=$(ssh "${SSH_OPTS[@]}" -n "$h" "pgrep -xc worker" || true)
    [[ "${r:-0}" == "$n" ]] || NOTES+=("$h workers running at end: ${r:-0}/$n")
done

stop_all
sleep 1

# --- collect -----------------------------------------------------------------
for hw in "${REMOTE[@]}"; do
    h=${hw%%:*}
    scp -q "${SSH_OPTS[@]}" "$h:$REMOTE_ROOT/$RUN_ID/worker_*.log" . 2> /dev/null || NOTES+=("no worker logs from $h")
    ssh "${SSH_OPTS[@]}" -n "$h" "rm -rf ~/$REMOTE_ROOT/$RUN_ID" 2> /dev/null
done
rm -rf data/pebble # routeStats state: not needed after the run, can be large

cat worker_*.log | sed -n 's/.*\[SINK\] //p' > sink.csv
cat worker_*.log | sed -n 's/.*\[SINKHIST\] //p' > sinkhist.txt
grep -h '\[CHECK\]' worker_*.log > check.txt 2> /dev/null || true

if [[ -n "$KAFKA_TOPICS" && "$DELETE_TOPIC" == 1 ]]; then
    for t in "${TOPICS[@]}"; do
        "$KAFKA_TOPICS" --bootstrap-server localhost:9092 --delete --topic "$t" >> topic.log 2>&1 || true
    done
fi

grep -l -i "panic\|fatal" ./*.log > /dev/null 2>&1 && NOTES+=("panic/fatal in: $(grep -l -i 'panic\|fatal' ./*.log | tr '\n' ' ')")
grep -q '\[PHASE\] .* start' producer.log || fail "producer did not start (see producer.log)"
[[ -s sink.csv ]] || fail "no [SINK] lines (see worker_*.log)"

if ((${#NOTES[@]})); then
    printf '%s\n' "${NOTES[@]}" > notes.txt
    if [[ $STOPPED_EARLY == 0 ]]; then
        fail "$(tr '\n' ';' < notes.txt)"
    fi
fi
echo ok > status
[[ $STOPPED_EARLY == 1 ]] && echo "stopped early (STOP)" >> status
exit 0
