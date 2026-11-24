#!/usr/bin/env bash
# Overhead of runtime batch size changes: keyBy stateful mapper job, CloudLab.
#
# The job (batchExperiments/staticBatchingBenchmarks, the keyby baseline):
#   Kafka source -> mapper -> keyBy -> worker x2 (stateful count) -> sink
# The producer, the source and the sink all run on node0, so the latency the
# sink measures (now - creation time) uses one clock: no clock skew.
#
# Fixed for every run (the only thing that changes is the batch size):
#   RATE records/s, PendingBatchTimeoutInterval 200 ms, 5 tasks on 4 nodes,
#   WARMUP_S seconds of warm-up then MEASURE_S seconds that are analysed.
#
# Cases (sizes 8, 32 and 128 KB; times are seconds after the producer starts):
#   static-8, static-32, static-128   one size for the whole run
#   increase     8 KB, then 32 KB, then 128 KB (three equal measured phases)
#   decrease     128 KB, then 32 KB, then 8 KB
#   sudden       128 KB, then 8 KB from the middle of the measured part
#   continuous   8, 32, 128, 32, 8, 32, ... KB, a change every STEP_S seconds
#   baseline-32  32 KB on the build from before the batch size work
#                (only if you built it: BASELINE_REF, see setup below)
#
# Usage, on node0 from the repo folder, with Kafka running (scripts/cloudlab/setup.sh):
#   bash scripts/overhead/overhead.sh setup           # once per experiment: build, copy to the nodes
#   bash scripts/overhead/overhead.sh all             # every case, REPS times, in random order
#   bash scripts/overhead/overhead.sh run increase 1  # one case (the number is the repetition)
#   bash scripts/overhead/overhead.sh list            # cases, schedules, and which runs are done
#   bash scripts/overhead/overhead.sh analyze         # tables and figures (scripts/overhead/analyze_overhead.py)
#
# A finished run is never redone, so you can stop `all` (Ctrl+C) and start it
# again later: it continues with the runs that are missing. To redo a run,
# delete its folder.
#
# Results: $RESULTS/<case>-rep<N>/ with
#   run.txt              settings and outcome of the run (status=ok if it worked)
#   sink_latency.csv.gz  one line per record: recv_unix_ms,latency_us
#   sink.csv             the sink's per-second lines: unix_ms,count,total,p50_ms,p99_ms,max_ms
#   batchsize.csv        every runtime size change: unix_ms,task,bytes
#   data/metricDB/       HoloStream metrics (throughput, backpressure, ...), every second
#   *.log, config.yaml, placement.txt
#
# Settings (environment variables, all optional):
#   RATE=6000  WARMUP_S=60  MEASURE_S=240  STEP_S=5  REPS=1
#   RESULTS=~/results/overhead  KAFKA_BIN=~/kafka_2.13-3.9.0/bin
#   NODE0=10.10.1.1  MAPPER_NODE=10.10.1.2  WORKER_NODE_A=10.10.1.3  WORKER_NODE_B=10.10.1.4
#     (3-node experiment: WORKER_NODE_B=10.10.1.3 puts both workers on node2)
#   REMOTE_DIR=HoloStream   folder in the home folder of the other nodes
#   BASELINE_REF=<git commit or branch> for setup: also build the old code as bin/baseline/

set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RESULTS="${RESULTS:-$HOME/results/overhead}"
KAFKA_BIN="${KAFKA_BIN:-$HOME/kafka_2.13-3.9.0/bin}"
NODE0="${NODE0:-10.10.1.1}"
MAPPER_NODE="${MAPPER_NODE:-10.10.1.2}"
WORKER_NODE_A="${WORKER_NODE_A:-10.10.1.3}"
WORKER_NODE_B="${WORKER_NODE_B:-10.10.1.4}"
REMOTE_DIR="${REMOTE_DIR:-HoloStream}"
RATE="${RATE:-6000}"
WARMUP_S="${WARMUP_S:-60}"
MEASURE_S="${MEASURE_S:-240}"
STEP_S="${STEP_S:-5}"
REPS="${REPS:-1}"
BASELINE_REF="${BASELINE_REF:-}"

TIMEOUT=200ms                  # pending batch timeout, the same in every run
LEAD_S="${LEAD_S:-45}"         # start-up time before the producer starts (time 0)
SMALL=8192; MEDIUM=32768; LARGE=131072
DURATION_S=$((WARMUP_S + MEASURE_S))
CASES="static-8 static-32 static-128 increase decrease sudden continuous baseline-32"

# Task placement: operator name and node. The source and the sink stay on node0
TASKS=("source $NODE0" "sink $NODE0" "mapper $MAPPER_NODE" "worker $WORKER_NODE_A" "worker $WORKER_NODE_B")

SSH_OPTS=(-o StrictHostKeyChecking=accept-new -o BatchMode=yes -o ConnectTimeout=10)

# ---------------------------------- helpers ----------------------------------

say() { echo "[$(date +%H:%M:%S)] $*"; }
now_ms() { date +%s%3N; }

# The nodes other than node0, each once
other_nodes() {
  local entry node
  for entry in "${TASKS[@]}"; do
    node=${entry#* }
    [ "$node" != "$NODE0" ] && echo "$node"
  done | sort -u
}

# Schedule of a case, as HOLO_BATCH_SCHEDULE reads it: seconds:bytes,...
# The first entry (time 0) is also the BatchSize the run starts with
schedule_for() {
  local third=$((MEASURE_S / 3))
  case "$1" in
    static-8)    echo "0:$SMALL" ;;
    static-32 | baseline-32) echo "0:$MEDIUM" ;;
    static-128)  echo "0:$LARGE" ;;
    increase)    echo "0:$SMALL,$((WARMUP_S + third)):$MEDIUM,$((WARMUP_S + 2 * third)):$LARGE" ;;
    decrease)    echo "0:$LARGE,$((WARMUP_S + third)):$MEDIUM,$((WARMUP_S + 2 * third)):$SMALL" ;;
    sudden)      echo "0:$LARGE,$((WARMUP_S + MEASURE_S / 2)):$SMALL" ;;
    continuous)
      # 8 -> 32 -> 128 -> 32 -> 8 ...: a quarter of the time at 8 KB, half at
      # 32 KB, a quarter at 128 KB
      local cycle=($SMALL $MEDIUM $LARGE $MEDIUM) t=0 i=0 out=""
      while [ "$t" -lt "$DURATION_S" ]; do
        out+="${out:+,}$t:${cycle[$((i % 4))]}"
        t=$((t + STEP_S)); i=$((i + 1))
      done
      echo "$out" ;;
    *) return 1 ;;
  esac
}

is_dynamic() { case "$1" in increase | decrease | sudden | continuous) return 0 ;; esac; return 1; }

# Worker binary for a case, relative to the repo (node0) or ~/REMOTE_DIR (other nodes)
bin_dir() { [ "$1" = baseline-32 ] && echo bin/baseline || echo bin; }

stop_all() {
  pkill -x baselineProducer 2> /dev/null
  pkill -x coordinator 2> /dev/null
  pkill -x worker 2> /dev/null
  local node
  for node in $(other_nodes); do
    ssh -n "${SSH_OPTS[@]}" "$node" 'pkill -x worker' 2> /dev/null
  done
  sleep 2
}

kafka_is_up() {
  timeout 1 bash -c "exec 3<> /dev/tcp/$NODE0/9092" 2> /dev/null
}

# config.yaml for one run: the repo's config.yaml with this run's settings.
# The repo's config.yaml itself is never changed
write_config() {
  local out=$1 batch_size=$2
  cp "$REPO/config.yaml" "$out/config.yaml"
  set_key() {
    grep -q "^$1:" "$out/config.yaml" || echo "$1: $2" >> "$out/config.yaml"
    sed -i -E "s#^($1):.*#\1: $2#" "$out/config.yaml"
  }
  set_key CoordinatorAddr "$NODE0:8888"
  set_key CoordinatorAPIAddr "$NODE0:9999"
  set_key CoordinatorMetricCollectorAddr "$NODE0:8887"
  set_key BatchSize "$batch_size"
  set_key MaxBatchSize "$LARGE"
  set_key EnablePendingBatchTimeout true
  set_key PendingBatchTimeoutInterval "$TIMEOUT"
  set_key TaskPlacementPolicy '"custom"'
  set_key CustomTaskPlacementFile '"./placement.txt"'
  set_key PartitionPolicy uniform
  set_key MetricsInterval 1s
  unset -f set_key

  local entry
  for entry in "${TASKS[@]}"; do
    echo "${entry% *}: ${entry#* }"
  done > "$out/placement.txt"
}

# Start one HoloStream worker process per task, on the task's node. Workers on
# the same node get ports 8900/8901, 8910/8911, ...
start_workers() {
  local run=$1 out=$2 bins=$3 env_vars=$4
  local -A count=()
  local entry node i port
  for entry in "${TASKS[@]}"; do
    node=${entry#* }
    i=${count[$node]:-0}
    count[$node]=$((i + 1))
    port=$((8900 + 10 * i))
    if [ "$node" = "$NODE0" ]; then
      (cd "$out" && exec env $env_vars HOLO_SINK_LATENCY_FILE="$out/sink_latency.csv" \
        nohup "$REPO/$bins/worker" "$port" "$((port + 1))" \
        > "worker_node0_$port.log" 2>&1 < /dev/null &)
    else
      ssh -n "${SSH_OPTS[@]}" "$node" "cd ~/$REMOTE_DIR/runs/$run && \
        env $env_vars nohup ~/$REMOTE_DIR/$bins/worker $port $((port + 1)) \
        > worker_$port.log 2>&1 < /dev/null &"
    fi
  done
}

# Number of records the producer put into the topic (Kafka's end offset)
topic_records() {
  "$KAFKA_BIN/kafka-get-offsets.sh" --bootstrap-server "$NODE0:9092" --topic "$1" 2> /dev/null \
    | awk -F: '{ n += $3 } END { print n + 0 }'
}

# Records the sink wrote so far (the file is flushed every second)
sink_records() {
  local f="$1/sink_latency.csv"
  [ -f "$f" ] || { echo 0; return; }
  echo $(($(wc -l < "$f") - 1))
}

# ---------------------------------- setup ------------------------------------

setup() {
  cd "$REPO" || exit 1
  export PATH="/usr/local/go/bin:$PATH"

  say "Checking ssh to the other nodes and their clocks"
  local node t0 t1 remote
  for node in $(other_nodes); do
    t0=$(now_ms)
    if ! remote=$(ssh -n "${SSH_OPTS[@]}" "$node" 'date +%s%3N'); then
      echo "Cannot ssh to $node. Log in to node0 with ssh -A (agent forwarding)." >&2
      exit 1
    fi
    t1=$(now_ms)
    echo "  $node: clock differs from node0 by about $((remote - (t0 + t1) / 2)) ms"
  done

  kafka_is_up || { echo "Kafka is not running on $NODE0:9092 (run scripts/cloudlab/setup.sh)" >&2; exit 1; }
  echo "  Kafka is running on $NODE0:9092"

  say "Building the current code"
  make build_worker build_coordinator build_client build_baseline_producer || exit 1

  if [ -n "$BASELINE_REF" ]; then
    say "Building the old code ($BASELINE_REF) into bin/baseline/"
    build_baseline || echo "  Baseline build FAILED: baseline-32 will be skipped." >&2
  fi

  say "Copying the workers to the other nodes"
  for node in $(other_nodes); do
    ssh -n "${SSH_OPTS[@]}" "$node" "mkdir -p ~/$REMOTE_DIR/bin/baseline ~/$REMOTE_DIR/runs" || exit 1
    copy_binary bin/worker "$node"
    [ -x bin/baseline/worker ] && copy_binary bin/baseline/worker "$node"
    echo "  $node: done"
  done
  mkdir -p "$RESULTS"
  say "Setup done. Next: bash scripts/overhead/overhead.sh all"
}

# Copy under a new name, then rename: works while an old worker still runs there
copy_binary() {
  scp "${SSH_OPTS[@]}" -q "$1" "$2:$REMOTE_DIR/$1.new" &&
    ssh -n "${SSH_OPTS[@]}" "$2" "mv ~/$REMOTE_DIR/$1.new ~/$REMOTE_DIR/$1"
}

# The old code, with today's benchmark job (same records, same sink, per-topic
# Kafka group) so that only the batching code differs
build_baseline() {
  local src="$RESULTS/.baseline-src"
  mkdir -p "$RESULTS"
  git worktree remove --force "$src" 2> /dev/null; rm -rf "$src"
  git worktree add --detach "$src" "$BASELINE_REF" > /dev/null || return 1
  mkdir -p "$src/batchExperiments/staticBatchingBenchmarks"
  cp batchExperiments/staticBatchingBenchmarks/baseline.go "$src/batchExperiments/staticBatchingBenchmarks/"
  rm -f "$src"/user/*.go
  cat > "$src/user/user.go" << 'EOF'
package user

import (
	"log"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/batchExperiments/staticBatchingBenchmarks"
)

// Written by scripts/overhead/overhead.sh for the baseline build
func DefaultDataflow() *dataflow.Dataflow {
	log.Println("[Job INFO] run keyby baseline dataflow")
	return staticBatchingBenchmarks.Keyby_Baseline_Query()
}
EOF
  mkdir -p bin/baseline
  local ok=0
  (cd "$src" && go build -o "$REPO/bin/baseline/worker" ./cmd/worker &&
    go build -o "$REPO/bin/baseline/coordinator" ./cmd/coordinator &&
    go build -o "$REPO/bin/baseline/client" ./cmd/client) || ok=1
  git worktree remove --force "$src" 2> /dev/null
  [ $ok -eq 0 ] && echo "  bin/baseline/: worker, coordinator, client"
  return $ok
}

# --------------------------------- one run -----------------------------------

run_one() {
  local case=$1 rep=$2
  local run="$case-rep$rep" out="$RESULTS/$case-rep$rep"
  local schedule bins first_size topic t0 started workers sent delivered last same fail=""

  schedule=$(schedule_for "$case") || { echo "Unknown case: $case (see: list)" >&2; return 1; }
  bins=$(bin_dir "$case")
  if [ ! -x "$REPO/$bins/worker" ] || [ ! -x "$REPO/$bins/coordinator" ]; then
    echo "== $run: $bins/worker is missing (run setup$([ "$case" = baseline-32 ] && echo ' with BASELINE_REF')), skipped"
    return 0
  fi
  if grep -qs '^status=ok' "$out/run.txt"; then
    echo "== $run: already done, skipped"
    return 0
  fi
  kafka_is_up || { echo "Kafka is not running on $NODE0:9092" >&2; return 1; }

  first_size=${schedule%%,*}; first_size=${first_size#*:}
  echo
  say "== $run  (start $((first_size / 1024)) KB, $RATE rec/s, ${DURATION_S}s)"
  stop_all
  rm -rf "$out"; mkdir -p "$out"
  write_config "$out" "$first_size"

  # Fresh topic every run
  topic="ovh-$run-$(date +%s)"
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$NODE0:9092" --create --topic "$topic" \
    --partitions 1 > /dev/null || { echo "Could not create topic $topic" >&2; return 1; }

  # The same config on every node, in a folder for this run
  local node
  for node in $(other_nodes); do
    ssh -n "${SSH_OPTS[@]}" "$node" "rm -rf ~/$REMOTE_DIR/runs && mkdir -p ~/$REMOTE_DIR/runs/$run" &&
      scp "${SSH_OPTS[@]}" -q "$out/config.yaml" "$node:$REMOTE_DIR/runs/$run/" ||
      { echo "Cannot reach $node" >&2; return 1; }
  done

  # Time 0: the producer starts then, and the schedule counts from then on
  # every node. Static runs have no schedule at all
  t0=$(($(now_ms) + LEAD_S * 1000))
  local env_vars="TOPIC=$topic HOLO_QUERY="
  is_dynamic "$case" && env_vars+=" HOLO_BATCH_SCHEDULE=$schedule HOLO_BATCH_SCHEDULE_START=$t0"

  (cd "$out" && exec env HOLO_QUERY= TOPIC="$topic" nohup "$REPO/$bins/coordinator" > coordinator.log 2>&1 < /dev/null &)
  sleep 2
  start_workers "$run" "$out" "$bins" "$env_vars"

  for _ in $(seq 30); do
    workers=$(grep -c 'New Worker registered' "$out/coordinator.log")
    [ "$workers" -ge "${#TASKS[@]}" ] && break
    sleep 1
  done
  if [ "$workers" -ne "${#TASKS[@]}" ]; then
    fail="only $workers of ${#TASKS[@]} workers registered"
  elif ! grep -q "run keyby baseline dataflow" "$out/coordinator.log"; then
    fail="the coordinator is not running the keyby baseline job"
  else
    (cd "$out" && "$REPO/$bins/client" deploy > client.log 2>&1)
    for _ in $(seq 20); do
      grep -q "All tasks deployed" "$out/coordinator.log" && break
      sleep 1
    done
    grep -q "All tasks deployed" "$out/coordinator.log" || fail="the job did not deploy (see coordinator.log)"
  fi
  if [ -z "$fail" ] && [ "$(now_ms)" -ge "$t0" ]; then
    fail="start-up took longer than ${LEAD_S}s"
  fi

  if [ -z "$fail" ]; then
    # Where each task runs, from the coordinator's placement plan
    awk '/Operator: / { op = $NF } /Address: / { print "   " op " -> " $NF }' "$out/coordinator.log"
    sleep "$(awk -v ms=$((t0 - $(now_ms))) 'BEGIN { print (ms > 0 ? ms / 1000 : 0) }')"
    started=$(now_ms)
    say "   producing for ${DURATION_S}s (until $(date -d "@$(((started / 1000) + DURATION_S))" +%H:%M:%S))"
    "$REPO/bin/baselineProducer" -rate "$RATE" -duration "${DURATION_S}s" -topic "$topic" \
      > "$out/producer.log" 2>&1

    # Wait until the sink stops receiving (no new record for 12 s, at most 3 min)
    last=-1; same=0
    for _ in $(seq 60); do
      sleep 3
      delivered=$(sink_records "$out")
      if [ "$delivered" = "$last" ]; then same=$((same + 1)); else same=0; last=$delivered; fi
      [ $same -ge 4 ] && break
    done
  fi

  sent=$(topic_records "$topic")
  stop_all
  delivered=$(sink_records "$out")

  # Collect the other nodes' logs and clean up there
  local f
  for node in $(other_nodes); do
    for f in $(ssh -n "${SSH_OPTS[@]}" "$node" "ls ~/$REMOTE_DIR/runs/$run/ | grep '^worker_.*\.log$'"); do
      scp "${SSH_OPTS[@]}" -q "$node:$REMOTE_DIR/runs/$run/$f" "$out/worker_${node}_${f#worker_}"
    done
    ssh -n "${SSH_OPTS[@]}" "$node" "rm -rf ~/$REMOTE_DIR/runs/$run"
  done

  grep -h '\[SINK\] [0-9]' "$out"/worker_*.log | sed 's/.*\[SINK\] //' > "$out/sink.csv"
  { echo "unix_ms,task,bytes"
    grep -h '\[BATCHSIZE\] [0-9]' "$out"/worker_*.log | sed 's/.*\[BATCHSIZE\] //' | sort; } > "$out/batchsize.csv"
  [ -f "$out/sink_latency.csv" ] && gzip -f "$out/sink_latency.csv"
  rm -rf "$out/data/pebble"

  local changes expected_changes=0
  changes=$(($(wc -l < "$out/batchsize.csv") - 1))
  if is_dynamic "$case"; then
    expected_changes=$(($(tr ',' '\n' <<< "$schedule" | wc -l) * 4))   # source, mapper, 2 workers
  fi
  if [ -z "$fail" ]; then
    if [ "$sent" -eq 0 ] || [ "$delivered" -eq 0 ]; then
      fail="no records (sent $sent, delivered $delivered)"
    elif [ "$changes" -ne "$expected_changes" ]; then
      fail="$changes batch size changes logged, expected $expected_changes"
    fi
  fi

  {
    echo "run=$run"
    echo "case=$case"
    echo "rep=$rep"
    echo "build=$bins"
    echo "schedule=$schedule"
    echo "rate=$RATE"
    echo "timeout=$TIMEOUT"
    echo "warmup_s=$WARMUP_S"
    echo "measure_s=$MEASURE_S"
    echo "t0_ms=$t0"
    echo "producer_start_ms=${started:-}"
    echo "topic=$topic"
    echo "records_sent=$sent"
    echo "records_delivered=$delivered"
    echo "size_changes=$changes"
    echo "finished_at=$(date -Is)"
    if [ -z "$fail" ]; then echo "status=ok"; else echo "status=failed: $fail"; fi
  } > "$out/run.txt"

  if [ -z "$fail" ]; then
    say "   done: sent $sent, delivered $delivered$([ "$sent" -ne "$delivered" ] && echo '  (NOT EQUAL)'), $changes size changes -> $out"
  else
    say "   FAILED: $fail. Logs in $out (the next 'all' retries it)"
  fi
}

# ---------------------------------- commands ---------------------------------

available_cases() {
  local c
  for c in $CASES; do
    [ "$c" = baseline-32 ] && [ ! -x "$REPO/bin/baseline/worker" ] && continue
    echo "$c"
  done
}

run_all() {
  local runs=() c r
  for c in $(available_cases); do
    for r in $(seq "$REPS"); do runs+=("$c $r"); done
  done
  local todo=()
  for c in "${runs[@]}"; do
    grep -qs '^status=ok' "$RESULTS/${c% *}-rep${c#* }/run.txt" || todo+=("$c")
  done
  say "${#todo[@]} of ${#runs[@]} runs to do, about $((${#todo[@]} * (DURATION_S + LEAD_S + 40) / 60)) minutes"
  [ -x "$REPO/bin/baseline/worker" ] || echo "   (no baseline build, so no baseline-32: see setup / BASELINE_REF)"
  # Random order, so that a slow period on the cluster does not hit one case only
  [ ${#todo[@]} -gt 0 ] && printf '%s\n' "${todo[@]}" | shuf | while read -r c r; do
    run_one "$c" "$r" < /dev/null
  done
  local failed=0
  for c in "${runs[@]}"; do
    grep -qs '^status=ok' "$RESULTS/${c% *}-rep${c#* }/run.txt" || failed=$((failed + 1))
  done
  echo
  if [ $failed -eq 0 ]; then
    say "All runs finished. Next: bash scripts/overhead/overhead.sh analyze"
  else
    say "$failed run(s) did not work (see: list). Run 'all' again to retry them."
  fi
}

list() {
  local c r status
  echo "Results: $RESULTS   rate $RATE rec/s, warm-up ${WARMUP_S}s + measured ${MEASURE_S}s"
  for c in $CASES; do
    printf '  %-12s %s\n' "$c" "$(schedule_for "$c" | cut -c1-90)"
    for r in $(seq "$REPS"); do
      status=$(grep -s '^status=' "$RESULTS/$c-rep$r/run.txt" | cut -d= -f2-)
      printf '      rep %s: %s\n' "$r" "${status:-not run}"
    done
  done
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  case "${1:-}" in
    setup) setup ;;
    all) run_all ;;
    run)
      [ $# -ge 2 ] || { echo "usage: $0 run <case> [rep]" >&2; exit 2; }
      run_one "$2" "${3:-1}" ;;
    list) list ;;
    analyze) python3 "$REPO/scripts/overhead/analyze_overhead.py" "$RESULTS" ;;
    *)
      echo "usage: $0 setup | all | run <case> [rep] | list | analyze" >&2
      echo "cases: $CASES" >&2
      exit 2 ;;
  esac
fi
