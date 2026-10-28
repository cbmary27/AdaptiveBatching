#!/usr/bin/env bash

# Five-minute spike-load experiment.
#
# 0:00 - 3:00  : 4,000 records/sec
# 3:00 - 3:35  : 12,000 records/sec
# 3:35 - 5:00  : 3,000 records/sec

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

WORKLOAD=spike \
MAPPAR=1 \
FILTERPAR=1 \
INITIAL_RATE=4000 \
INITIAL_SECS=180 \
SPIKE_RATE=12000 \
SPIKE_SECS=35 \
RECOVERY_RATE=3000 \
RECOVERY_SECS=85 \
"$SCRIPT_DIR/run_kmf.sh" 3000 300