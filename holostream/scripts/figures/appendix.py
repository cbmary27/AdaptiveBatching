import sys, textwrap, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
for f in fm.findSystemFonts():
    if "Inter" in f: fm.fontManager.addfont(f)
plt.rcParams["font.family"] = ["Inter", "DejaVu Sans"]
TXT, SUB, ACC = "#2b2b2b", "#555555", "#257de0"
S = [
 ("Setup", [
  "CloudLab: node0 runs Kafka, the producer, the sink and the coordinator; 3 worker nodes run the operators (Xeon E5-2450).",
  "Static baseline = 32 KB batches, 200 ms timeout. Controllers may grow batches up to 128 KB.",
  "One controller changes per run; everything else is identical.",
  "Correctness: taxi and join outputs are checked for lost or duplicated events: 0 violations in every run.",
  "3 runs per policy in every experiment."]),
 ("Max throughput", [
  "Raise the input rate in 30 s steps: x1.3 at a time, then 6 finer steps between the last pass and the first fail.",
  "A step passes if the sink delivers at least 95% of the input, p50 is not climbing and stays under 2 s, and the producer really sends at least 97% of the target.",
  "Max throughput = highest step that passed, so values land on a fixed grid of steps.",
  "Producer limits: taxi about 138k events/s (all taxi policies tie near it); skew reached 179k, so skew's 165k is the pipeline's limit."]),
 ("Latency at fixed load, and low load", [
  "Input fixed at 70% of static's max throughput: taxi 89.1k, skew 96.5k, join 13.7k events/s (join = total of its two producers).",
  "60 s warm-up, then p50 and p99 over every event in the next 120 s.",
  "Latency = time from the producer stamping an event (before Kafka) to the sink receiving it; both on node0, so one clock.",
  "Low load: each run starts at the 70% rate and lowers the input every 30 s without restarting; each point skips the first 10 s of its step."]),
 ("Spike, and reading the plots", [
  "Spike (taxi): 60 s at 10k, then 130k for 15 s, then 90 s at 10k events/s. routeStats runs with parallelism 1, so the spike is above max throughput and a backlog builds.",
  "Bars: mean of the runs, each dot = one run. Lines: mean (low load) or middle run (spike); shaded band = lowest to highest run.",
  "Percentages compare means against static and name their metric (p50, p99 or throughput)."]),
]
fig = plt.figure(figsize=(13.333, 7.5))
fig.text(0.04, 0.95, "Appendix: how we measure", fontsize=24, fontweight="bold", color=TXT, va="top")
r = fig.canvas.get_renderer(); H = fig.get_window_extent().height
def block(h, items, x, y):
    fig.text(x, y, h, fontsize=16, fontweight="bold", color=ACC, va="top")
    yy = y - 0.055
    for it in items:
        fig.text(x, yy, "•", fontsize=13, color=SUB, va="top")
        t = fig.text(x + 0.015, yy, "\n".join(textwrap.wrap(it, 66)), fontsize=11.5, color=TXT, va="top", linespacing=1.3)
        yy -= t.get_window_extent(r).height / H + 0.012
    return yy
y1 = min(block(*S[0], 0.04, 0.85), block(*S[1], 0.52, 0.85))
y2 = y1 - 0.025
block(*S[2], 0.04, y2); end = block(*S[3], 0.52, y2)
print("bottom", end)
fig.savefig(sys.argv[1], dpi=200); print("ok")
