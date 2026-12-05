#!/usr/bin/env bash
# Prepare a fresh CloudLab experiment for HoloStream. Run it on node0 from the
# repository root, right after cloning. It only sets up the machines and never
# starts a job, so it is the same for every test.
#
#   scripts/cloudlab/setup.sh         # everything: steps 1-6 below
#   scripts/cloudlab/setup.sh push    # steps 5-6 only: rebuild, copy to the workers
#
# Steps (a step that is already done is skipped, so running it again is fine):
#   1. packages: C compiler (the Kafka client library uses cgo), Java (for
#      Kafka), sqlite3 (to look at the metrics DB)
#   2. Go, the version go.mod asks for, in /usr/local/go
#   3. Kafka in ~/kafka_2.13-3.9.0, advertised on node0's LAN address, running
#      in the background
#   4. config.yaml: the three coordinator addresses point at node0
#   5. make: builds everything in bin/
#   6. copies bin/worker and config.yaml to ~/HoloStream on each worker node
#
# Log in to node0 with `ssh -A` (agent forwarding): step 6 uses your key to
# reach the worker nodes, like the scp in the Discussion 5 slides.
#
# Settings (environment variables, all optional):
#   NODE0_IP      node0's LAN address (default: its 10.10.1.x address)
#   WORKER_NODES  the worker nodes' LAN addresses (default "10.10.1.2 10.10.1.3")
#   REMOTE_DIR    folder on the worker nodes, inside the home folder
#                 (default HoloStream)
set -euo pipefail

WORKER_NODES="${WORKER_NODES:-10.10.1.2 10.10.1.3}"
REMOTE_DIR="${REMOTE_DIR:-HoloStream}"
KAFKA_VERSION=3.9.0
KAFKA_DIR="$HOME/kafka_2.13-$KAFKA_VERSION"
KAFKA_PROPS="$KAFKA_DIR/config/kraft/reconfig-server.properties"
export PATH="/usr/local/go/bin:$PATH"

if [ ! -f go.mod ] || [ ! -f config.yaml ]; then
  echo "Run this from the repository root (the folder with go.mod and config.yaml)" >&2
  exit 1
fi

# node0's address on the experiment LAN (10.10.1.x in the small-lan profile).
# The machine also has a public address, the one you ssh to, but the nodes
# talk to each other over the LAN.
NODE0_IP="${NODE0_IP:-$(hostname -I | tr ' ' '\n' | grep -m1 '^10\.10\.1\.' || true)}"
if [ -z "$NODE0_IP" ]; then
  echo "No 10.10.1.x address on this machine. Set NODE0_IP=<node0's LAN address>" >&2
  exit 1
fi

step() {
  echo
  echo "==> $*"
}

# 1. Packages
install_packages() {
  local packages=(build-essential openjdk-17-jre-headless sqlite3 curl)
  if dpkg -s "${packages[@]}" > /dev/null 2>&1; then
    echo "Already installed: ${packages[*]}"
    return
  fi
  # Right after boot, automatic updates can hold the apt lock for a while:
  # wait for it instead of failing
  sudo apt-get -o DPkg::Lock::Timeout=300 update -qq
  sudo DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=300 \
    install -y -qq "${packages[@]}"
}

# 2. Go
install_go() {
  local version arch
  version=$(awk '$1 == "go" { print $2; exit }' go.mod)   # e.g. 1.25.6
  if go version 2> /dev/null | grep -q "go$version "; then
    echo "Go $version is already installed"
  else
    case "$(uname -m)" in
      x86_64) arch=amd64 ;;
      aarch64) arch=arm64 ;;
      *) echo "Unknown CPU type $(uname -m)" >&2; exit 1 ;;
    esac
    curl -fsSL -o /tmp/go.tgz "https://go.dev/dl/go$version.linux-$arch.tar.gz"
    sudo rm -rf /usr/local/go
    sudo tar -C /usr/local -xzf /tmp/go.tgz
    rm /tmp/go.tgz
  fi
  # Put Go on the PATH of every new terminal too
  grep -qs '/usr/local/go/bin' ~/.bashrc || echo 'export PATH=/usr/local/go/bin:$PATH' >> ~/.bashrc
  go version
}

# 3. Kafka
kafka_is_up() {
  timeout 1 bash -c "exec 3<> /dev/tcp/$NODE0_IP/9092" 2> /dev/null
}

install_kafka() {
  if [ ! -d "$KAFKA_DIR" ]; then
    curl -fsSL -o /tmp/kafka.tgz \
      "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/kafka_2.13-$KAFKA_VERSION.tgz"
    tar -C "$HOME" -xzf /tmp/kafka.tgz
    rm /tmp/kafka.tgz
  fi

  # Kafka tells every client which address to use from then on: its
  # "advertised listener". The default, localhost, would send a source task
  # on node1 to node1 itself, so advertise node0's LAN address.
  sed -i "s#^advertised.listeners=.*#advertised.listeners=PLAINTEXT://$NODE0_IP:9092,CONTROLLER://localhost:9093#" \
    "$KAFKA_PROPS"

  if kafka_is_up; then
    echo "Kafka is already running"
  else
    # Format Kafka's data folder the first time. It lives in /tmp, so after a
    # reboot it is gone and gets formatted again.
    local log_dir
    log_dir=$(awk -F= '$1 == "log.dirs" { print $2 }' "$KAFKA_PROPS")
    if [ ! -f "$log_dir/meta.properties" ]; then
      "$KAFKA_DIR/bin/kafka-storage.sh" format --standalone \
        -t "$("$KAFKA_DIR/bin/kafka-storage.sh" random-uuid)" -c "$KAFKA_PROPS"
    fi
    "$KAFKA_DIR/bin/kafka-server-start.sh" -daemon "$KAFKA_PROPS"   # in the background
    for _ in $(seq 1 60); do
      kafka_is_up && break
      sleep 0.5
    done
    if ! kafka_is_up; then
      echo "Kafka did not start, see $KAFKA_DIR/logs/server.log" >&2
      exit 1
    fi
  fi
  echo "Kafka is running on $NODE0_IP:9092"
}

# 4. config.yaml: replace the host part of the three coordinator addresses,
# e.g. "CoordinatorAddr: localhost:8888" -> "CoordinatorAddr: 10.10.1.1:8888"
set_coordinator_address() {
  sed -i -E "s#^(CoordinatorAddr|CoordinatorAPIAddr|CoordinatorMetricCollectorAddr): *[^:]+:#\1: $NODE0_IP:#" \
    config.yaml
  grep -E '^Coordinator' config.yaml
}

# 5. Build
build() {
  make build
  ls bin
}

# 6. Copy the worker and the config to every worker node
push_to_workers() {
  local ssh_opts=(-o StrictHostKeyChecking=accept-new -o BatchMode=yes -o ConnectTimeout=10)
  for node in $WORKER_NODES; do
    if ! ssh "${ssh_opts[@]}" "$node" "mkdir -p $REMOTE_DIR/bin"; then
      echo "Cannot ssh to $node. Did you log in to node0 with ssh -A?" >&2
      exit 1
    fi
    # Copy under a new name, then rename: this also works while an old worker
    # is still running there (overwriting a running program fails)
    scp "${ssh_opts[@]}" -q bin/worker "$node:$REMOTE_DIR/bin/worker.new"
    scp "${ssh_opts[@]}" -q config.yaml "$node:$REMOTE_DIR/config.yaml"
    ssh "${ssh_opts[@]}" "$node" "mv $REMOTE_DIR/bin/worker.new $REMOTE_DIR/bin/worker"
    echo "$node: bin/worker and config.yaml are in ~/$REMOTE_DIR"
  done
}

case "${1:-all}" in
  all)
    step "1/6 Packages"; install_packages
    step "2/6 Go"; install_go
    step "3/6 Kafka"; install_kafka
    step "4/6 config.yaml"; set_coordinator_address
    step "5/6 Build"; build
    step "6/6 Copy to the worker nodes"; push_to_workers
    echo
    echo "Ready: coordinator and Kafka on $NODE0_IP, workers on $WORKER_NODES (~/$REMOTE_DIR)."
    echo "Run 'source ~/.bashrc' (or open a new terminal) so that go is on your PATH."
    ;;
  push)
    step "Build"; build
    step "Copy to the worker nodes"; push_to_workers
    ;;
  *)
    echo "Usage: $0 [push]" >&2
    exit 1
    ;;
esac
