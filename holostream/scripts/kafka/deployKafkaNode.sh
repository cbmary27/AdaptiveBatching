#!/usr/bin/env bash
set -euo pipefail
fail() { echo "Kafka setup: $*" >&2; exit 1; }
MODE=${1:-local}
# Preserve explicit broker-list invocation for existing Linux deployments.
if [[ "$MODE" != local && "$MODE" != cloudlab ]]; then
    [[ "$MODE" =~ ^[0-9.,]+$ ]] || fail 'Use local, cloudlab, or an explicit comma-separated IPv4 broker list.'
    [[ $(uname -s) == Linux ]] || fail 'Explicit multi-broker deployment requires Linux; use local on macOS.'
    legacy_deploy() {
set -euxo pipefail

# Define Kafka version and download URL
KAFKA_VERSION="3.9.0/kafka_2.13-3.9.0.tgz"
KAFKA_PKG="kafka_2.13-3.9.0.tgz"
KAFKA_DIR="kafka_2.13-3.9.0"
BROKER_IPS=$(echo "$*" | tr -d ' ')
KAFKA_DOWNLOAD_URL="https://archive.apache.org/dist/kafka/$KAFKA_VERSION"
CONFIG="config/kraft/reconfig-server.properties"

# Download & extract Kafka if needed
if [ ! -d "$KAFKA_DIR" ]; then
  if [ ! -f "$KAFKA_PKG" ]; then
    echo "Downloading Kafka..."
    wget $KAFKA_DOWNLOAD_URL
  fi
  echo "Extracting Kafka..."
    tar -xzf $KAFKA_PKG
fi
cd "$KAFKA_DIR"
[ -f "$CONFIG" ] || cp config/kraft/server.properties "$CONFIG"

IFS=',' read -ra IPS <<< "$BROKER_IPS"

VOTERS=""
NODE_ID=1

# Get the primary interface
PRIMARY_IFACE=$(ip route get 1.1.1.1 | awk '{print $5; exit}')

# Check if an interface was found
if [ -z "$PRIMARY_IFACE" ]; then
    echo "ERROR: Could not automatically determine the primary network interface via default route."
    echo "Please check network configuration or set advertised.listeners manually in $CONFIG"
  exit 1
fi

echo "Identified primary interface: $PRIMARY_IFACE"
# Get the private address of that primary interface
CURRENT_IP=$(hostname -I | tr ' ' '\n' | grep -E '^10\.|^172\.|^192\.168\.' | head -n 1)

# Check if private address was found
if [ -z "$CURRENT_IP" ]; then
    echo "ERROR: Could not automatically determine the external IP address."
    echo "Please set advertised.listeners manually in $CONFIG"
     # Fallback to localhost
    CURRENT_IP="localhost"
fi

# Extract the IPs and construct the voters string
for ip in "${IPS[@]}"; do
  ip=$(echo "$ip" | xargs) 
  if [ -z "$VOTERS" ]; then
    VOTERS="${NODE_ID}@${ip}:9093"
  else
    VOTERS="${VOTERS},${NODE_ID}@${ip}:9093"
  fi

  # If current node IP matches, set node.id
  if [[ "$ip" == "${CURRENT_IP}" ]]; then
    sed -i "s|^node.id=.*|node.id=${NODE_ID}|" "$CONFIG"
    echo "Assigned node.id=${NODE_ID} for current node ($CURRENT_IP)"
  fi

  ((NODE_ID++))
done

# Update controller.quorum.voters
if grep -q '^controller.quorum.voters=' "$CONFIG"; then
    sed -i "s|^controller.quorum.voters=.*|controller.quorum.voters=${VOTERS}|" "$CONFIG"
else
    echo "controller.quorum.voters=${VOTERS}" >> "$CONFIG"
fi

echo "Updated controller.quorum.voters=${VOTERS} in $CONFIG"

PARTITIONS=${#IPS[@]}
# Update partition count
sed -i "s|^num.partitions=.*|num.partitions=${PARTITIONS}|" "$CONFIG"

# Find your data dir from the config (defaults to /tmp/kraft-combined-logs)
LOG_DIR=$(grep '^log.dirs=' "$CONFIG" | cut -d'=' -f2)
mkdir -p "$LOG_DIR"

# Format storage if first run
if [ ! -f "$LOG_DIR/meta.properties" ]; then
  echo ">>> Formatting storage (no meta.properties found)"
  # Use a fixed CLUSTER_ID for all nodes in the cluster
  CLUSTER_ID="hi5lupemSWui6TOy7mQlTA"
  bin/kafka-storage.sh format -t "$CLUSTER_ID" -c "$CONFIG"
  echo -e "auto.create.topics.enable=true\nmessage.timestamp.type=LogAppendTime" >> "$CONFIG"

fi

echo "Setting advertised.listeners to IP: $CURRENT_IP"

# set 'listeners='
sed -i "s|^listeners=.*|listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093|" "$CONFIG"

# set 'advertised.listeners='
sed -i "s|^advertised.listeners=.*|advertised.listeners=PLAINTEXT://${CURRENT_IP}:9092|" "$CONFIG"

echo ">>> Current listener configuration in $CONFIG:"
grep -E "^listeners=|^advertised.listeners=" "$CONFIG"

echo ">>> Starting Kafka server in KRaft mode"
bin/kafka-server-start.sh "$CONFIG"
    }
    legacy_deploy "$@"
    exit
fi
VERSION=3.9.0
KAFKA_HOME=${KAFKA_HOME:-$HOME/kafka_2.13-$VERSION}
case "$MODE" in local|cloudlab) ;; *) fail 'Usage: deployKafkaNode.sh local|cloudlab';; esac
case $(uname -s) in Darwin|Linux) ;; *) fail 'Unsupported OS';; esac
command -v java >/dev/null && java -version >/dev/null 2>&1 || fail 'Install Java 17 (macOS: brew install openjdk@17; Ubuntu: sudo apt-get install openjdk-17-jre-headless), then rerun.'
command -v python3 >/dev/null || fail 'Install Python 3 and rerun.'
command -v nc >/dev/null || fail 'Install netcat and rerun.'
if [[ ! -x "$KAFKA_HOME/bin/kafka-topics.sh" ]]; then
    command -v curl >/dev/null || fail 'Install curl and rerun.'
    archive=$(mktemp)
    curl -fL --retry 2 "https://archive.apache.org/dist/kafka/$VERSION/kafka_2.13-$VERSION.tgz" -o "$archive" || { rm -f "$archive"; fail 'Download failed; check network and disk space.'; }
    mkdir -p "$KAFKA_HOME"
    tar -xzf "$archive" --strip-components=1 -C "$KAFKA_HOME" || { rm -f "$archive"; fail 'Extraction failed; check disk space and permissions.'; }
    rm -f "$archive"
fi
BIN="$KAFKA_HOME/bin"
ready() { "$BIN/kafka-topics.sh" --bootstrap-server localhost:9092 --command-config "$CLIENT_CONFIG" --list >/dev/null 2>&1; }
CLIENT_CONFIG=$(mktemp)
trap 'rm -f "$CLIENT_CONFIG"' EXIT
printf 'request.timeout.ms=3000\ndefault.api.timeout.ms=5000\n' > "$CLIENT_CONFIG"
if nc -z localhost 9092 2>/dev/null; then
    ready || fail 'Port 9092 is occupied but Kafka did not respond. Inspect the existing service; no changes made.'
    echo 'Kafka already running. Reusing existing broker.'
    if [[ "$MODE" == cloudlab ]]; then echo 'Ensure existing broker advertises the experiment IP if remote clients need Kafka.'; fi
    exit 0
fi
IP=127.0.0.1
if [[ "$MODE" == cloudlab ]]; then
    IP=${COORD_IP:-$(python3 -c 'import socket; print(socket.gethostbyname("node0"))' 2>/dev/null || true)}
    [[ -n "$IP" && "$IP" != 127.* ]] || fail 'Cannot resolve node0 experiment IP. Set COORD_IP to the experiment IPv4 address and rerun.'
fi
CONFIG="$KAFKA_HOME/config/kraft/holostream-$MODE.properties"
DATA=${KAFKA_DATA_DIR:-$HOME/.local/share/holostream-kafka/$MODE}
mkdir -p "$DATA"
python3 - "$KAFKA_HOME/config/kraft/server.properties" "$CONFIG" "$IP" "$DATA" "$MODE" <<'PY'
import sys
from pathlib import Path
src,dst,ip,data,mode=sys.argv[1:]
values={'listeners':f'PLAINTEXT://{"127.0.0.1" if mode=="local" else "0.0.0.0"}:9092,CONTROLLER://{ip}:9093','advertised.listeners':f'PLAINTEXT://{ip}:9092','controller.quorum.voters':f'1@{ip}:9093','log.dirs':data,'message.timestamp.type':'LogAppendTime','auto.create.topics.enable':'true'}
lines=[line for line in Path(src).read_text().splitlines() if line.split('=',1)[0].strip() not in values]
Path(dst).write_text('\n'.join(lines+[f'{k}={v}' for k,v in values.items()])+'\n')
PY
if [[ ! -f "$DATA/meta.properties" ]]; then
    [[ -z $(ls -A "$DATA") ]] || fail "Storage $DATA is nonempty but has no metadata; inspect it before proceeding."
    "$BIN/kafka-storage.sh" format -t "$("$BIN/kafka-storage.sh" random-uuid)" -c "$CONFIG" || fail 'Storage initialization failed.'
fi
"$BIN/kafka-server-start.sh" -daemon "$CONFIG" || fail 'Kafka startup failed.'
for ((i=0;i<15;i++)); do
    if ready; then echo "Kafka ready at $IP:9092"; exit 0; fi
    sleep 2
done
fail "Kafka did not become ready. Inspect $KAFKA_HOME/logs/server.log and check ports 9092/9093."
