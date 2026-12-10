#!/usr/bin/env bash
# Rebuild every figure of our final presentation from the result tables in
# results/final/ (committed in the repo; no CloudLab needed).
#
#   scripts/figures/make_figures.sh                     # -> figures/ (repo: holostream/figures/)
#   scripts/figures/make_figures.sh <results> <outdir>  # other results, e.g. your own rerun
#
# Needs Python 3 with matplotlib (pip install matplotlib). Run from holostream/.
set -euo pipefail
cd "$(dirname "$0")/../.."
R="${1:-results/final}"
OUT="${2:-figures}"
mkdir -p "$OUT"
S=scripts/figures

# 1-4: headline (skew), latency per pipeline, low load, capacity + latency per pipeline
python3 "$S/final_figures.py" "$R" "$OUT"
# 5: why busy has a high p99 on taxi (latency over time, static vs busy, one run)
python3 "$S/busy_timeline.py" "$R" "$OUT/5_appendix_busy_taxi.png"
# 6: spike test (p99 and p50 over time)
python3 "$S/spike_figure.py" "$R/spike/final-spike3/per_rep_timeline.csv" "$OUT/6_spike_taxi.png" p99
python3 "$S/spike_figure.py" "$R/spike/final-spike3/per_rep_timeline.csv" "$OUT/6_spike_taxi_p50.png" p50
# 0: appendix slides (method, pipelines); text only, no data
python3 "$S/appendix.py" "$OUT/0_appendix_method.png"
python3 "$S/pipelines.py" "$OUT/0_appendix_pipelines.png"

echo "Figures written to $OUT/"
