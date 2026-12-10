import sys, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
from matplotlib import font_manager as fm
for f in fm.findSystemFonts():
    if "Inter" in f: fm.fontManager.addfont(f)
plt.rcParams["font.family"] = ["Inter", "DejaVu Sans"]
TXT, SUB, ACC, EDGE = "#2b2b2b", "#555555", "#257de0", "#9c9c9c"
fig = plt.figure(figsize=(13.333, 7.5)); ax = fig.add_axes([0, 0, 1, 1]); ax.set_xlim(0, 100); ax.set_ylim(0, 56.25); ax.axis("off")
ax.text(3, 52.5, "Appendix: pipelines and parallelism", fontsize=24, fontweight="bold", color=TXT, va="top")
ax.text(3, 48.3, "×N = tasks running that operator (set with HoloStream's SetParallelism). Source and sink run on node0; every other task is placed round robin on the\n3 worker nodes, so each hop between operators crosses the network.",
        fontsize=11.5, color=SUB, va="top", linespacing=1.35)
W, H = 10.2, 4.6
def box(x, y, name, n, node0=False):
    multi = n > 1
    ax.add_patch(FancyBboxPatch((x - W/2, y - H/2), W, H, boxstyle="round,pad=0,rounding_size=0.8",
                 fc="#e8f1fc" if multi else "#f4f4f4", ec=ACC if multi else EDGE, lw=1.6 if multi else 1))
    ax.text(x, y + 0.75, name, ha="center", va="center", fontsize=11, color=TXT)
    ax.text(x, y - 1.15, f"×{n}" + ("  (node0)" if node0 else ""), ha="center", va="center", fontsize=11,
            color=ACC if multi else SUB, fontweight="bold" if multi else "normal")
def arrow(x1, y1, x2, y2, label=None):
    ax.annotate("", (x2, y2), (x1, y1), arrowprops=dict(arrowstyle="-|>", color=EDGE, lw=1.3, shrinkA=0, shrinkB=0))
    if label: ax.text(x2 + W/2, y2 + H/2 + 0.5, label, ha="center", va="bottom", fontsize=10.5, color=ACC, fontweight="bold")
def chain(y, ops, title, runs, x0=26, dx=12.3):
    ax.text(3, y + 1.6, title, fontsize=15, fontweight="bold", color=ACC, va="center")
    ax.text(3, y - 0.2, runs, fontsize=10.5, color=SUB, va="top", linespacing=1.3)
    xs = [x0 + i * dx for i in range(len(ops))]
    for i, (name, n, key) in enumerate(ops):
        box(xs[i], y, name, n, node0=(i == 0 or i == len(ops) - 1))
        if i: arrow(xs[i-1] + W/2, y, xs[i] - W/2, y, key)
chain(38, [("Kafka source", 1, None), ("parse", 1, None), ("clean", 1, None), ("tripMetrics", 1, None), ("routeStats", 2, "keyBy route"), ("sink", 1, None)],
      "NYC taxi", "final-taxi3, rampdown-taxi\n7 tasks; spike run (final-spike3)\nuses routeStats ×1, 6 tasks")
chain(26, [("Kafka source", 1, None), ("parse", 2, None), ("aggregate", 3, "keyBy device"), ("sink", 1, None)],
      "Skewed keyBy", "final-skew, rampdown-skew\n7 tasks; 80% of events\nhit one aggregate task")
# join: two lanes merging
yT, yL, yM = 15.2, 5.2, 10.2
ax.text(3, yM + 1.6, "Two-stream join", fontsize=15, fontweight="bold", color=ACC, va="center")
ax.text(3, yM - 0.2, "final-join\n10 tasks", fontsize=10.5, color=SUB, va="top", linespacing=1.3)
x = [26, 38.3, 50.6, 62.9, 75.2, 87.5]
for y, side in [(yT, "trips"), (yL, "locations")]:
    box(x[0], y, f"{side} source", 1, node0=True); box(x[1], y, "parse", 1); box(x[2], y, "validate", 1)
    arrow(x[0] + W/2, y, x[1] - W/2, y); arrow(x[1] + W/2, y, x[2] - W/2, y)
box(x[3], yM, "join", 2); box(x[4], yM, "reconcile", 1); box(x[5], yM, "sink", 1, node0=True)
arrow(x[2] + W/2, yT, x[3] - W/2, yM + 1.2); arrow(x[2] + W/2, yL, x[3] - W/2, yM - 1.2)
ax.text(x[3], yM + H/2 + 0.5, "keyBy replay ID", ha="center", va="bottom", fontsize=10.5, color=ACC, fontweight="bold")
arrow(x[3] + W/2, yM, x[4] - W/2, yM); arrow(x[4] + W/2, yM, x[5] - W/2, yM)
fig.savefig(sys.argv[1], dpi=200); print("ok")
