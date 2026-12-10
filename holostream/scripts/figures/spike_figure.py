import csv, sys, statistics as st, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
for f in fm.findSystemFonts():
    if "Inter" in f: fm.fontManager.addfont(f)
plt.rcParams.update({"font.family": ["Inter", "DejaVu Sans"], "font.size": 15, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.edgecolor": "#9c9c9c", "savefig.dpi": 200})
SRC, OUT = sys.argv[1], sys.argv[2]
M = sys.argv[3] if len(sys.argv) > 3 else "p99"
TXT, SUB = "#2b2b2b", "#6b6b6b"
COL = {"static": "#8c8c8c", "batchadapt": "#257de0", "busy": "#f47230", "timeout": "#00b894"}
ORDER = ["static", "timeout", "busy", "batchadapt"]
d = {}
for r in csv.DictReader(open(SRC)):
    d.setdefault(r["policy"], {}).setdefault(int(r["second"]), {})[r["rep"]] = (int(r["records"]), float(r[M + "_ms"]))
T0, T1 = -15, 50
xs = list(range(T0, T1 + 1))
fig, (ax, bx) = plt.subplots(2, 1, figsize=(14, 7.6), sharex=True, gridspec_kw={"height_ratios": [1.9, 1]})
for a in (ax, bx):
    a.axvspan(0, 15, color="#f0f0f0", zorder=0)
    a.grid(axis="y", color="#e6e6e6"); a.set_axisbelow(True)
ax.text(7.5, 21, "spike: 130k events/s", ha="center", va="center", color=SUB, fontsize=13)
for p in ORDER:
    lo, med, hi, thr = [], [], [], []
    for x in xs:
        v = d[p].get(x, {})
        p99 = sorted(t[1] for t in v.values()); n = [t[0] for t in v.values()]
        lo.append(p99[0]); hi.append(p99[-1]); med.append(st.median(p99)); thr.append(st.median(n) / 1000)
    ax.fill_between(xs, lo, hi, color=COL[p], alpha=0.16, lw=0)
    ax.plot(xs, med, color=COL[p], lw=2.4, label=p)
    bx.plot(xs, thr, color=COL[p], lw=2.2)
ax.set_yscale("log"); ax.set_ylim(15, 30000)
ax.set_yticks([20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 20000])
ax.set_yticklabels(["20", "50", "100", "200", "500", "1 s", "2 s", "5 s", "10 s", "20 s"])
ax.set_ylabel(M + " latency in each second (ms)\nline = middle of 3 runs")
lab50 = {"batchadapt": (23, 650, "batchadapt: peak 1.0 s"), "static": (23, 2200, "static: peak 2.4 s, timeout: 2.1 s"),
       "busy": (27, 9000, "busy: peak 6.1 s in 2 runs, 21 s in the 3rd\n(that run drains its backlog until 39 s)")}
lab = {"batchadapt": (23, 650, "batchadapt: peak 1.1 s"), "static": (23, 2200, "static: peak 2.4 s, timeout: 2.2 s"),
       "busy": (27, 9000, "busy: peak 6.2 s in 2 runs, 21 s in the 3rd\n(that run drains its backlog until 39 s)")}
for p, (x, y, s) in (lab50 if M == "p50" else lab).items():
    ax.text(x, y, s, color=TXT, fontsize=13, va="center",
            bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.8))
    ax.plot([], [])
ax.legend(loc="lower left", frameon=False, ncol=4, bbox_to_anchor=(0.0, 0.99), fontsize=13.5)
inp = [130 if 0 <= x < 15 else 10 for x in xs]
bx.step(xs, inp, where="post", color=TXT, lw=1.3, ls=(0, (4, 3)))
bx.text(-14.5, 22, "input", color=TXT, fontsize=12.5)
bx.set_ylim(0, 150); bx.set_yticks([0, 50, 100, 150])
bx.set_ylabel("delivered\n(k events/s)")
bx.set_xlabel("seconds since the spike started")
bx.set_xlim(T0, T1)
ax.set_title(f"Taxi load spike: batchadapt halves the peak {M}; busy delivers too slowly and falls behind",
             loc="left", fontsize=16.5, fontweight="bold", color=TXT, pad=40)
fig.text(0.01, 0.012, "Input 10k → 130k events/s for 15 s → 10k (routeStats parallelism 1, so 130k is above capacity and a backlog builds). "
         f"Each run gives one {M} per second; line = the middle of the 3 runs, band = lowest to highest run, gray area = spike, peak values = mean of the runs' highest 1 s {M}. 0 count violations. Method: see appendix.",
         color=SUB, fontsize=11.5, wrap=True)
fig.tight_layout(rect=(0, 0.06, 1, 1)); fig.savefig(OUT); print("ok")
