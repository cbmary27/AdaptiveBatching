import csv, sys, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
for f in fm.findSystemFonts():
    if "Inter" in f: fm.fontManager.addfont(f)
plt.rcParams.update({"font.family": ["Inter", "DejaVu Sans"], "font.size": 15, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.edgecolor": "#9c9c9c", "savefig.dpi": 200})
R, OUT = sys.argv[1], sys.argv[2]
TXT, SUB = "#2b2b2b", "#6b6b6b"
fig, ax = plt.subplots(figsize=(13, 6.4))
for p, col, lab in [("static", "#8c8c8c", "static"), ("busy", "#f47230", "busy")]:
    rows = [list(map(float, x)) for x in csv.reader(open(f"{R}/experiments/final-taxi3/runs/latency/{p}/rep2/sink.csv"))]
    t0 = rows[0][0]; rows = [r for r in rows if (r[0] - t0) / 1000 >= 5]
    ax.plot([(r[0] - t0) / 1000 for r in rows], [r[4] for r in rows], color=col, lw=2.2, label=lab)
ax.axvspan(0, 60, color="#f2f2f2", zorder=0); ax.text(30, 15, "warm-up (not measured)", ha="center", color=SUB, fontsize=13)
for t in (36.5, 70.5, 104.5, 138.5, 172.5):
    ax.annotate("", (t, 240), (t, 258), arrowprops=dict(arrowstyle="-|>", color="#f47230", lw=1.4))
ax.text(103, 275, "every ~34 s busy halves parse's and clean's batches to 1 KB; the senders back up (bp ~45%), it undoes it 2 s later",
        ha="center", color=TXT, fontsize=13)
ax.set_xlim(0, 182); ax.set_ylim(0, 290)
ax.set_xlabel("time in run (s)"); ax.set_ylabel("p99 latency in each second (ms)")
ax.grid(axis="y", color="#e6e6e6"); ax.set_axisbelow(True)
ax.legend(loc="upper left", frameon=False, bbox_to_anchor=(0.0, 0.9))
ax.set_title("NYC taxi at 89.1k events/s: busy's high p99 comes from periodic 3-4 s bursts, not a constant offset",
             loc="left", fontsize=16, fontweight="bold", color=TXT, pad=12)
fig.text(0.01, 0.01, "One run each (rep 2); all 3 busy reps show the same 34 s pattern. Between bursts busy's per-second p99 is a little above static's (~105 vs ~95 ms). "
         "From the busy logs: receiver < 50% busy → shrink 2 KB → 1 KB; 2 s later 'too busy after shrink, back'; the 30 s floor hold expires and it shrinks again.",
         color=SUB, fontsize=11.5, wrap=True)
fig.tight_layout(rect=(0, 0.07, 1, 1)); fig.savefig(OUT); print("ok")
