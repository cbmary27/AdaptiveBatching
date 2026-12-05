#!/usr/bin/env bash
set -euo pipefail
NODES="" LABEL="${LABEL:-join_local}" bash "$(dirname "$0")/run_join_mn.sh"
