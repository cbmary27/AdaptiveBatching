#!/usr/bin/env bash
# Shared settings and helpers for the static batching benchmark scripts.
# Sourced by the other scripts - edit the values below if your CloudLab
# experiment uses different node names, IPs or folders.

# Repo on node0 (where the scripts are run)
REPO_DIR="${REPO_DIR:-$HOME/Fall26-Team-8/holostream}"

# node0 runs Kafka, coordinator, source, sink, producer and 2 workers
NODE0_IP="${NODE0_IP:-10.10.1.1}"

# Remote nodes and their LAN IPs, in placement order: mapper, worker, worker
REMOTE_NODES=(node1 node2 node3)
REMOTE_IPS=(10.10.1.2 10.10.1.3 10.10.1.4)

# Folder on the remote nodes that holds bin/worker and config.yaml
# (relative to the remote home directory)
REMOTE_DIR="HoloStream"

# 2 workers on node0 + 1 per remote node
EXPECTED_WORKERS=$((2 + ${#REMOTE_NODES[@]}))

# Kafka
KAFKA_VERSION_DIR="kafka_2.13-3.9.0"
KAFKA_DIR="$HOME/$KAFKA_VERSION_DIR"
KAFKA_URL="https://archive.apache.org/dist/kafka/3.9.0/$KAFKA_VERSION_DIR.tgz"
KAFKA_BOOTSTRAP="localhost:9092"

# Where each run's results are stored (one folder per run)
RESULTS_DIR="${RESULTS_DIR:-$HOME/results}"

log() { echo "[$(date +%H:%M:%S)] $*"; }
die() { log "ERROR: $*"; exit 1; }

# True if Kafka answers on the bootstrap address
kafka_up() {
	"$KAFKA_DIR/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" \
		--list >/dev/null 2>&1
}

# Start Kafka in the background (keeps running when the SSH session closes).
# Log: ~/kafka.log. Does nothing if Kafka is already running.
start_kafka() {
	kafka_up && return 0
	# deployKafkaNode.sh works relative to the current folder, so run it from ~
	log "Starting Kafka (log: ~/kafka.log)"
	(cd ~ && nohup bash "$REPO_DIR/scripts/kafka/deployKafkaNode.sh" \
		"$NODE0_IP" >~/kafka.log 2>&1 </dev/null &)
	for _ in $(seq 1 60); do
		if kafka_up; then
			log "Kafka is up"
			return 0
		fi
		sleep 2
	done
	die "Kafka did not start within 2 minutes - check ~/kafka.log"
}

# Stop coordinator, producer and all workers (local and remote). Kafka is
# left running. Safe to call when nothing is running.
stop_job() {
	pkill -f "bin/[c]oordinator" || true
	pkill -f "bin/[b]aselineProducer" || true
	pkill -f "bin/[w]orker" || true
	for n in "${REMOTE_NODES[@]}"; do
		ssh -n -o ConnectTimeout=5 "$n" 'pkill -f "bin/[w]orker"' || true
	done
}
