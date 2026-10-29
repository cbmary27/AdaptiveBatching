#!/usr/bin/env bash
# One-time setup on node0 of a new CloudLab experiment. Run after cloning the
# repo (log in with `ssh -A` so node0 can reach node1-3):
#
#   bash ~/Fall26-Team-8/holostream/staticBatchingBenchmarks/bashScripts/setup.sh
#
# Installs packages and Go, builds HoloStream, configures config.yaml and the
# custom placement file, downloads Kafka and prepares node1-3.
set -euo pipefail
source "$(dirname "$0")/common.sh"

GO_VERSION="1.25.6"

# Packages
log "Installing packages"
sudo apt-get update -y
sudo apt-get install -y build-essential default-jre sqlite3

# Go
export PATH="$PATH:/usr/local/go/bin"
if ! go version 2>/dev/null | grep -q "go$GO_VERSION"; then
	log "Installing Go $GO_VERSION"
	wget -q -O "/tmp/go$GO_VERSION.tgz" \
		"https://go.dev/dl/go$GO_VERSION.linux-amd64.tar.gz"
	sudo rm -rf /usr/local/go
	sudo tar -C /usr/local -xzf "/tmp/go$GO_VERSION.tgz"
	grep -q '/usr/local/go/bin' ~/.bashrc ||
		echo 'export PATH=$PATH:/usr/local/go/bin' >>~/.bashrc
fi
go version

# Build
log "Building HoloStream"
cd "$REPO_DIR"
make

# config.yaml: coordinator addresses, custom placement, 1s metrics
log "Configuring config.yaml"
sed -i "s/^CoordinatorAddr: .*/CoordinatorAddr: $NODE0_IP:8888/" config.yaml
sed -i "s/^CoordinatorAPIAddr: .*/CoordinatorAPIAddr: $NODE0_IP:9999/" config.yaml
sed -i "s/^CoordinatorMetricCollectorAddr: .*/CoordinatorMetricCollectorAddr: $NODE0_IP:8887/" config.yaml
sed -i 's/^TaskPlacementPolicy: .*/TaskPlacementPolicy: "custom"/' config.yaml
sed -i 's/^MetricsInterval: .*/MetricsInterval: 1s/' config.yaml
grep -E "^(Coordinator|TaskPlacementPolicy|MetricsInterval|BatchSize|PendingBatchTimeoutInterval)" config.yaml

# Placement: source/sink on node0, mapper and the two workers on node1-3
log "Writing custom placement"
printf "source: %s\nsink: %s\nmapper: %s\nworker: %s\nworker: %s\n" \
	"$NODE0_IP" "$NODE0_IP" "${REMOTE_IPS[0]}" "${REMOTE_IPS[1]}" \
	"${REMOTE_IPS[2]}" >scripts/taskPlacement/customPlacement.txt
cat scripts/taskPlacement/customPlacement.txt

# Kafka download (deployKafkaNode.sh expects it in the home directory)
cd ~
if [ ! -d "$KAFKA_DIR" ] && [ ! -f "$KAFKA_VERSION_DIR.tgz" ]; then
	log "Downloading Kafka"
	wget -q "$KAFKA_URL"
fi

# Remote nodes: accept host keys and create the worker folder
for n in "${REMOTE_NODES[@]}"; do
	log "Preparing $n"
	ssh -o StrictHostKeyChecking=accept-new "$n" "mkdir -p ~/$REMOTE_DIR/bin" ||
		die "cannot reach $n (did you log in with ssh -A?)"
done

log "Setup done. Next: bash $(dirname "$0")/experiments.sh base_8000"
