#!/usr/bin/env bash
# The static batching experiments we ran, on node0. Each run goes from start
# to finish (clean, topic, coordinator, workers, deploy, producer, drain) and
# saves its results to ~/results/<name>/ (metric DB, all logs, config.yaml,
# placement and run_info.txt). Kafka is started if it is not running.
#
#   bash experiments.sh <name>   # run one experiment
#   bash experiments.sh all      # run all of them in a row
#   bash experiments.sh stop     # stop everything (Kafka keeps running)
#
# Log in with `ssh -A` so node0 can reach node1-3.
set -uo pipefail
source "$(dirname "$0")/common.sh"

# name | rate | artificial delay on node3 | delay starts after
# All runs: 3m, default batching (32KB / 200ms)
EXPERIMENTS=(
	"base_8000            8000 0     0s"
	"strag50_8000         8000 50us  0s"
	"strag100_8000        8000 100us 0s"
	"strag100after60_8000 8000 100us 60s"
	"strag100after60_3000 3000 100us 60s"
)
DURATION="3m"
BATCH_SIZE=32768
TIMEOUT="200ms"

# The worker on this node gets the artificial delay (worker:4)
STRAGGLER_NODE="node3"

# How long the sink total must stay unchanged before the run counts as drained
DRAIN_STABLE_SECONDS=15
DRAIN_MAX_SECONDS=300

# Pause between runs with `all` so ports and Kafka settle
PAUSE_SECONDS=10

# Run one experiment: run_experiment <name> <rate> <delay> <after>
run_experiment() {
	local name="$1" rate="$2" delay="$3" after="$4"
	local topic="keyby-$name"
	local out="$RESULTS_DIR/$name"

	[ -e "$out" ] && die "$out already exists - move or delete it first"
	[ -x "$REPO_DIR/bin/worker" ] || die "bin/worker not found - run setup.sh"
	start_kafka

	# Stop everything if the run fails or is interrupted
	trap 'status=$?; if [ $status -ne 0 ]; then log "Run failed - stopping all processes"; stop_job; fi' EXIT

	mkdir -p "$out"
	cd "$REPO_DIR"

	# Make sure nothing from an earlier run is still running
	stop_job
	sleep 2

	log "Run $name: rate=$rate/s duration=$DURATION delay=$delay (on $STRAGGLER_NODE) after=$after"
	sed -i "s/^BatchSize: .*/BatchSize: $BATCH_SIZE/" config.yaml
	sed -i "s/^PendingBatchTimeoutInterval: .*/PendingBatchTimeoutInterval: $TIMEOUT/" config.yaml

	# Copy the worker binary and config to the remote nodes
	for n in "${REMOTE_NODES[@]}"; do
		log "Syncing worker and config to $n"
		ssh -n "$n" "mkdir -p ~/$REMOTE_DIR/bin" || die "cannot reach $n (did you log in with ssh -A?)"
		scp -q bin/worker "$n:~/$REMOTE_DIR/bin/"
		scp -q config.yaml "$n:~/$REMOTE_DIR/"
	done

	# Fresh topic, so the consumer never resumes from an older run's offsets
	log "Creating topic $topic"
	"$KAFKA_DIR/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" \
		--create --topic "$topic" --partitions 1 \
		--config message.timestamp.type=LogAppendTime >/dev/null ||
		die "could not create topic $topic (does it already exist?)"

	# Coordinator (fresh metric DB)
	rm -rf data
	log "Starting coordinator"
	nohup ./bin/coordinator >"$out/coordinator.log" 2>&1 </dev/null &
	sleep 2
	pgrep -f "bin/[c]oordinator" >/dev/null || die "coordinator exited - see $out/coordinator.log"

	# Workers: 2 on node0, 1 on each remote node. Only the worker on
	# STRAGGLER_NODE gets the delay settings
	log "Starting workers"
	TOPIC="$topic" nohup ./bin/worker 8900 8901 >"$out/worker_a.log" 2>&1 </dev/null &
	TOPIC="$topic" nohup ./bin/worker 8910 8911 >"$out/worker_b.log" 2>&1 </dev/null &
	for n in "${REMOTE_NODES[@]}"; do
		local delay_env=""
		if [ "$n" = "$STRAGGLER_NODE" ] && [ "$delay" != "0" ]; then
			delay_env="ARTIFICIAL_DELAY=$delay ARTIFICIAL_DELAY_AFTER=$after"
		fi
		ssh -n "$n" "cd ~/$REMOTE_DIR && rm -rf data && TOPIC=$topic $delay_env nohup ./bin/worker 8900 8901 > worker.log 2>&1 < /dev/null &"
	done

	# Wait until all workers are registered
	local registered=0
	for _ in $(seq 1 30); do
		registered=$(grep -c "New Worker registered" "$out/coordinator.log" || true)
		[ "$registered" -ge "$EXPECTED_WORKERS" ] && break
		sleep 2
	done
	[ "$registered" -eq "$EXPECTED_WORKERS" ] ||
		die "$registered workers registered, expected $EXPECTED_WORKERS"
	log "$registered workers registered"
	if [ "$delay" != "0" ]; then
		ssh -n "$STRAGGLER_NODE" "grep Straggler ~/$REMOTE_DIR/worker.log" ||
			die "the worker on $STRAGGLER_NODE did not pick up the delay"
	fi

	# Deploy the job and wait until all tasks run
	log "Deploying job"
	./bin/client deploy >"$out/client.log" 2>&1 || die "deploy failed - see $out/client.log"
	for _ in $(seq 1 30); do
		grep -q "All tasks deployed and running" "$out/coordinator.log" && break
		sleep 2
	done
	grep -q "All tasks deployed and running" "$out/coordinator.log" ||
		die "tasks did not start - see $out/coordinator.log"
	grep -A 12 "Placement plan" "$out/coordinator.log" >"$out/placement.txt" || true
	cat "$out/placement.txt"

	# Produce
	log "Producing $rate records/s for $DURATION"
	./bin/baselineProducer -rate "$rate" -duration "$DURATION" -topic "$topic" \
		>"$out/producer.log" 2>&1 || die "producer failed - see $out/producer.log"

	# Wait until the sink has received everything (total stops increasing)
	log "Producer done - waiting for the pipeline to drain"
	local last="" cur="" stable=0 waited=0
	while [ "$stable" -lt "$DRAIN_STABLE_SECONDS" ] && [ "$waited" -lt "$DRAIN_MAX_SECONDS" ]; do
		sleep 5
		waited=$((waited + 5))
		cur=$(grep -h "\[SINK\]" "$out/worker_a.log" "$out/worker_b.log" 2>/dev/null |
			tail -1 | cut -d, -f3)
		if [ -n "$cur" ] && [ "$cur" = "$last" ]; then
			stable=$((stable + 5))
		else
			stable=0
		fi
		last="$cur"
		log "  sink total: ${cur:-none}"
	done

	# Stop: coordinator first, then the workers
	log "Stopping job"
	stop_job
	sleep 2

	# Collect results
	log "Saving results to $out"
	cp -r data/metricDB "$out/"
	cp config.yaml "$out/"
	cp scripts/taskPlacement/customPlacement.txt "$out/"
	for n in "${REMOTE_NODES[@]}"; do
		scp -q "$n:~/$REMOTE_DIR/worker.log" "$out/worker_$n.log" || true
	done

	local db_total
	db_total=$(sqlite3 "$out/metricDB/metricCollector.db" \
		"SELECT ROUND(SUM(metric_value)) FROM metrics WHERE operator_id LIKE 'sink%' AND metric_type = 'InputRate' AND metric_value > 0;" 2>/dev/null || echo "?")

	cat >"$out/run_info.txt" <<EOF
run_name:       $name
date:           $(date '+%Y-%m-%d %H:%M:%S')
git_commit:     $(git rev-parse --short HEAD)
topic:          $topic
rate:           $rate
duration:       $DURATION
batch_size:     $BATCH_SIZE
timeout:        $TIMEOUT
straggler_node: $STRAGGLER_NODE
artificial_delay:       $delay
artificial_delay_after: $after
sink_total_log: ${last:-none}
sink_total_db:  $db_total
EOF
	cat "$out/run_info.txt"
	trap - EXIT
	log "Done: $name"
}

# Look up an experiment by name and run it in a subshell, so a failed run
# does not stop `all`
run_by_name() {
	local entry fields
	for entry in "${EXPERIMENTS[@]}"; do
		read -ra fields <<<"$entry"
		if [ "${fields[0]}" = "$1" ]; then
			(set -e; run_experiment "${fields[@]}")
			return
		fi
	done
	die "unknown experiment $1"
}

usage() {
	sed -n '2,11p' "$0"
	echo "Experiments:"
	printf '  %s\n' "${EXPERIMENTS[@]}"
	exit 1
}

[ $# -eq 1 ] || usage

case "$1" in
stop)
	log "Stopping coordinator, producer and workers"
	stop_job
	;;
all)
	failed=()
	for entry in "${EXPERIMENTS[@]}"; do
		read -ra fields <<<"$entry"
		log "=== ${fields[0]} ==="
		# Not `run_by_name || ...`: that would turn off set -e inside the run
		run_by_name "${fields[0]}"
		[ $? -eq 0 ] || failed+=("${fields[0]}")
		sleep "$PAUSE_SECONDS"
	done
	log "All done: $((${#EXPERIMENTS[@]} - ${#failed[@]}))/${#EXPERIMENTS[@]} succeeded"
	[ ${#failed[@]} -eq 0 ] || log "Failed: ${failed[*]}"
	;;
-h | --help | help)
	usage
	;;
*)
	run_by_name "$1"
	;;
esac
