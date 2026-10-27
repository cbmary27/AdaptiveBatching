#!/usr/bin/env bash
set -euo pipefail

# To be run on node0 AFTER Kafka, the coordinator, workers, and the pipeline have been started/deployed

WORKLOAD="${1:-3}"
DURATION="${DURATION:-60s}"
RATE="${RATE:-3000}"
INITIAL_RATE="${INITIAL_RATE:-4000}"
SPIKE_RATE="${SPIKE_RATE:-8000}"
RECOVERY_RATE="${RECOVERY_RATE:-3000}"
INITIAL_DURATION="${INITIAL_DURATION:-10s}"
SPIKE_DURATION="${SPIKE_DURATION:-30s}"
RECOVERY_DURATION="${RECOVERY_DURATION:-20s}"

case "$WORKLOAD" in
  1) DESCRIPTION="constant_${RATE}rps" ;;
  3) DESCRIPTION="spike_${INITIAL_RATE}-${SPIKE_RATE}-${RECOVERY_RATE}rps" ;;
  *) echo "Unsupported workload ID: $WORKLOAD (use 1=constant or 3=spike/recovery)" >&2; exit 2 ;;
esac

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

STAMP="$(date +%Y%m%d_%H%M%S)"
if [[ -z "${TOPIC:-}" ]]; then
  echo "Set TOPIC to the same fresh topic used when starting the coordinator/pipeline." >&2
  echo "Example: export TOPIC=keyby_spike_${STAMP}" >&2
  exit 2
fi
RUN_NAME="${RUN_NAME:-keyby_${DESCRIPTION}_${STAMP}}"
LOG_DIR="${LOG_DIR:-logs/staticBatchingBenchmarks/${RUN_NAME}}"
mkdir -p "$LOG_DIR"

# Record exactly what was requested for this run.
{
  echo "run_name=$RUN_NAME"
  echo "topic=$TOPIC"
  echo "workload=$WORKLOAD"
  echo "duration=$DURATION"
  echo "rate=$RATE"
  echo "initial_rate=$INITIAL_RATE"
  echo "spike_rate=$SPIKE_RATE"
  echo "recovery_rate=$RECOVERY_RATE"
  echo "initial_duration=$INITIAL_DURATION"
  echo "spike_duration=$SPIKE_DURATION"
  echo "recovery_duration=$RECOVERY_DURATION"
  echo "started_at=$(date -Is)"
} | tee "$LOG_DIR/run_config.txt"

# Build only the producer. Build/deploy the pipeline separately per README.
make build_baseline_producer

ARGS=(
  -workload "$WORKLOAD"
  -duration "$DURATION"
  -topic "$TOPIC"
  -rate "$RATE"
  -initial-rate "$INITIAL_RATE"
  -spike-rate "$SPIKE_RATE"
  -recovery-rate "$RECOVERY_RATE"
  -initial-duration "$INITIAL_DURATION"
  -spike-duration "$SPIKE_DURATION"
  -recovery-duration "$RECOVERY_DURATION"
)

printf '\nStarting workload %s on topic %s\n' "$WORKLOAD" "$TOPIC"
printf 'Logs: %s\n\n' "$LOG_DIR"
./bin/baselineProducer "${ARGS[@]}" 2>&1 | tee "$LOG_DIR/producer.log"
echo "finished_at=$(date -Is)" | tee -a "$LOG_DIR/run_config.txt"
echo "Producer finished. Save the matching metric database and coordinator/worker logs using the README workflow."
