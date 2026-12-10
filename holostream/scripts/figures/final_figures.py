import csv, os, statistics as st, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
R = sys.argv[1]; OUT = sys.argv[2]; os.makedirs(OUT, exist_ok=True)
for f in fm.findSystemFonts():
    if "Inter" in f: fm.fontManager.addfont(f)
plt.rcParams.update({"font.family": ["Inter", "DejaVu Sans"], "font.size": 17, "axes.titlesize": 20, "axes.labelsize": 17,
    "xtick.labelsize": 16, "ytick.labelsize": 15, "axes.spines.top": False, "axes.spines.right": False,
    "axes.edgecolor": "#9c9c9c", "axes.labelcolor": "#2b2b2b", "xtick.color": "#2b2b2b", "ytick.color": "#555555",
    "figure.dpi": 100, "savefig.dpi": 200})
COL = {"static": "#8c8c8c", "batchadapt": "#257de0", "busy": "#f47230", "timeout": "#00b894"}
NAME = {"static": "static", "batchadapt": "batchadapt", "busy": "busy", "timeout": "timeout"}
TXT = "#2b2b2b"; SUB = "#6b6b6b"
def rows(p): return list(csv.DictReader(open(os.path.join(R, p))))
def per_policy(p, key, filt=lambda r: r["status"] == "ok"):
    d = {}
    for r in rows(p):
        if filt(r) and r.get(key) not in (None, ""): d.setdefault(r["policy"], []).append(float(r[key]))
    return d
def grid(ax, axis="y"):
    ax.grid(axis=axis, color="#e6e6e6", linewidth=1); ax.set_axisbelow(True)
def bars(ax, data, order, scale=1.0, fmt="{:.0f}", highlight=None, base=None, what="", short=False, lb=(), fs=16):
    xs = range(len(order))
    for i, p in enumerate(order):
        v = [x * scale for x in data[p]]; m = st.mean(v)
        alpha = 1.0 if (highlight is None or p in highlight) else 0.35
        ax.bar(i, m, width=0.62, color=COL[p], alpha=alpha, zorder=2)
        ax.scatter([i + (k - (len(v)-1)/2) * 0.09 for k in range(len(v))], v, s=34, color="white",
                   edgecolor="#2b2b2b", linewidth=1.2, zorder=3)
        lab = ("≥" if p in lb else "") + fmt.format(m)
        if base and p != base:
            b = st.mean([x * scale for x in data[base]]); pct = (m / b - 1) * 100
            lab += ("\n{:+.0f}%".format(pct) if short else "\n{:+.0f}% {} vs static".format(pct, what)).replace("-", "−")
        ax.text(i, max(v) * 1.03, lab, ha="center", va="bottom", color=TXT, fontsize=fs, fontweight="bold" if p in (highlight or []) else "normal")
    ax.set_xticks(list(xs)); ax.set_xticklabels([NAME[p] for p in order])
    grid(ax)
import textwrap
def note(fig, paras, width=125):
    """Method notes under the plot. Returns the bottom margin (figure fraction) the notes need."""
    lines = []
    for p in paras: lines += textwrap.wrap(p, width)
    fig.text(0.01, 0.012, "\n".join(lines), color=SUB, fontsize=13, ha="left", va="bottom", linespacing=1.35)
    return (len(lines) * 13 * 1.35 / 72 + 0.25) / fig.get_figheight()
CAP_NOTE = ("How max throughput is measured: the input rate goes up in 30 s steps (x1.3 each time, then 6 finer steps between the last pass "
    "and the first fail). A step passes when the sink delivers at least 95% of the input, p50 latency is not climbing (by no more than 200 ms or 50% within the step) "
    "and stays under 2 s, and the producer really sends at least 97% of the target rate. Max throughput = the highest step that passed, so values land on that step grid.")
def lat_note(rate, cap, pipe):
    return (f"How latency is measured: constant input of {rate} events/s = 70% of static's max throughput ({cap} events/s); 60 s warm-up, "
            "then p50/p99 over every event in the next 120 s. Latency = time from the producer stamping an event (before Kafka) to the sink receiving it. "
            "Producer and sink both run on node0, so both timestamps come from one clock.")
def setup_note(n):
    return (f"Setup: CloudLab, node0 (Kafka, producer, sink, coordinator) + 3 worker nodes, Xeon E5-2450. Static = 32 KB batches, 200 ms timeout; "
            f"controllers may grow batches up to 128 KB. {n} runs per policy; bar = mean of the runs, each dot = one run; % = change of the mean vs static. "
            "Outputs checked for lost/duplicated events: 0 violations.")

SETUP = "CloudLab: node0 (Kafka, source, sink) + 3 worker nodes, Xeon E5-2450. Static = 32 KB batches, 200 ms timeout. Bar = mean, each dot = one run. 0 correctness violations."

# 1. headline: skew, static vs batchadapt
cap = per_policy("experiments/final-skew/capacity_runs.csv", "capacity_rps")
lat = per_policy("experiments/final-skew/latency_runs.csv", "p99_ms")
n = len(cap["static"])
fig, (a1, a2) = plt.subplots(1, 2, figsize=(13, 6.6))
o = ["static", "batchadapt"]
bars(a1, cap, o, scale=1e-3, fmt="{:.0f}k", highlight=o, base="static", what="throughput")
a1.set_ylabel("max throughput (k events/s)"); a1.set_title("Max throughput (higher is better)", loc="left", color=TXT)
a1.set_ylim(0, 215)
bars(a2, lat, o, fmt="{:.0f} ms", highlight=o, base="static", what="p99")
a2.set_ylabel("p99 end-to-end latency (ms)"); a2.set_title("p99 at 96.5k events/s (lower is better)", loc="left", color=TXT)
a2.set_ylim(0, 270)
fig.suptitle("Skewed keyBy: batchadapt handles 13% more load with 72% lower p99",
             x=0.01, ha="left", fontsize=19, fontweight="bold", color=TXT)
b = note(fig, [f"Max throughput = highest 30 s ramp step where the sink keeps up (≥95% of input). p99 at 70% of static's max. {n} runs per policy, bar = mean, dot = one run. Method: see appendix."])
fig.tight_layout(rect=(0, b, 1, 1)); fig.savefig(f"{OUT}/1_headline_skew.png"); plt.close(fig)

# 2. latency at 70% load, one figure per pipeline (all 4 policies)
P4 = ["static", "batchadapt", "busy", "timeout"]
EXTRA = {"taxi3": "Taxi's max throughput is a tie for all policies (124-133k, close to the taxi producer's own limit of about 138k events/s).",
         "skew": "",
         "join": "Join input comes from two producers (one per stream); the rate is the total of both."}
for pipe, rate, title, ylim, cap in [
    ("taxi3", "89.1k", "NYC taxi at 89.1k events/s: timeout and batchadapt cut p99 by ~20%", 220, "127.3k"),
    ("skew", "96.5k", "Skewed keyBy at 96.5k events/s: every controller cuts p99 by 67-74%", 270, "137.9k"),
    ("join", "13.7k", "Two-stream join at 13.7k events/s: every controller cuts p99 by 56-73%", 650, "19.6k")]:
    lat = per_policy(f"experiments/final-{pipe}/latency_runs.csv", "p99_ms")
    n = len(lat["static"])
    fig, ax = plt.subplots(figsize=(12, 6.6))
    bars(ax, lat, P4, fmt="{:.0f} ms", base="static", what="p99")
    ax.set_ylabel("p99 end-to-end latency (ms)"); ax.set_ylim(0, ylim)
    ax.set_title(title, loc="left", fontsize=19, fontweight="bold", color=TXT, pad=14)
    b = note(fig, [f"Input fixed at 70% of static's max throughput ({cap} events/s); p99 over 120 s after 60 s warm-up. {n} runs per policy, bar = mean, dot = one run. Method: see appendix."])
    fig.tight_layout(rect=(0, b, 1, 1)); fig.savefig(f"{OUT}/2_latency_{pipe.replace('3','')}.png"); plt.close(fig)

# 3. low load: p50/p99 vs input rate
for pipe, label in [("taxi", "NYC taxi"), ("skew", "Skewed keyBy")]:
    for metric, mlabel in [("p50_ms", "median (p50)"), ("p99_ms", "p99")]:
        d = {}
        for r in rows(f"low_rate_experiments/final-rampdown-{pipe}/rampdown_steps.csv"):
            if r["status"] != "ok" or not r[metric]: continue
            d.setdefault(r["policy"], {}).setdefault(float(r["rate_rps"]), []).append(float(r[metric]))
        fig, ax = plt.subplots(figsize=(12, 6.6)); labels = []
        for p in P4:
            xs = sorted(d[p]); m = [st.mean(d[p][x]) for x in xs]
            lo = [min(d[p][x]) for x in xs]; hi = [max(d[p][x]) for x in xs]
            X = [x / 1000 for x in xs]
            ax.fill_between(X, lo, hi, color=COL[p], alpha=0.15, linewidth=0)
            ax.plot(X, m, color=COL[p], linewidth=2.6, marker="o", markersize=8, markeredgecolor="white", markeredgewidth=1.5, label=NAME[p])
            labels.append([m[0], f"{NAME[p]}  {m[0]:.0f} ms", X[0]])
        top = max(l[0] for l in labels); gap = top * 0.075
        labels.sort(key=lambda l: l[0]); prev = None
        for l in labels:
            y = l[0] if prev is None else max(l[0], prev + gap); prev = y
            ax.text(l[2] - 1.2, y, l[1], color=TXT, fontsize=15, ha="left", va="center")
        reps = len(next(iter(d["static"].values())))
        ax.set_xlabel("input rate (k events/s)  —  the run steps down from left to right over time"); ax.set_ylabel(f"{mlabel} end-to-end latency (ms)")
        ax.set_xlim(max(X) + 3, -14); ax.set_ylim(0, None); grid(ax, "both")
        ax.set_xticks([10, 20, 30, 40, 50, 60, 70, 80, 90] if pipe == "taxi" else [10, 20, 30, 40, 50, 60, 70, 80, 90, 100])
        pass  # lines are named at their left end
        TT = {("taxi","p50_ms"): "NYC taxi: as load falls, static gets slower, the controllers stay low",
              ("taxi","p99_ms"): "NYC taxi p99: static climbs to 460 ms at low load; batchadapt and timeout stay at or below 100 ms",
              ("skew","p50_ms"): "Skewed keyBy: as load falls, static gets slower, the controllers stay low",
              ("skew","p99_ms"): "Skewed keyBy: the controllers keep p99 far below static at every load"}
        ax.set_title(TT[(pipe, metric)], loc="left", fontsize=17, fontweight="bold", color=TXT, pad=14, wrap=True)
        b = note(fig, [f"Each run lowers the input every 30 s without restarting; {mlabel} per step, first 10 s skipped. {reps} runs per policy, line = mean, band = min-max. Method: see appendix."])
        fig.tight_layout(rect=(0, b, 1, 1)); fig.savefig(f"{OUT}/3_lowload_{pipe}_{metric[:3]}.png"); plt.close(fig)

from matplotlib.patches import Patch
def dual(ax, d50, d99, order, lmax):
    w = 0.38
    b50 = st.mean(d50["static"]); b99 = st.mean(d99["static"])
    for i, p in enumerate(order):
        for off, d, base, alpha in [(-w/2 - 0.01, d50, b50, 0.42), (w/2 + 0.01, d99, b99, 1.0)]:
            v = d[p]; m = st.mean(v); x = i + off
            ax.bar(x, m, width=w, color=COL[p], alpha=alpha, zorder=2)
            ax.scatter([x + (k - (len(v)-1)/2) * 0.08 for k in range(len(v))], v, s=18, color="white", edgecolor="#2b2b2b", linewidth=1, zorder=3)
            lab = f"{m:.0f}"
            if p != "static": lab += "\n{:+.0f}%".format((m / base - 1) * 100).replace("-", "−")
            ax.text(x, max(v) + lmax * 0.012, lab, ha="center", va="bottom", color=TXT, fontsize=11.5, linespacing=1.1)
    ax.set_xticks(range(len(order))); ax.set_xticklabels([NAME[p] for p in order]); grid(ax)
    ax.legend(handles=[Patch(color="#8c8c8c", alpha=0.42, label="p50 (median)"), Patch(color="#8c8c8c", label="p99")],
              loc="upper right", frameon=False, fontsize=13)

# 4. one figure per pipeline: max throughput + p99 at 70% load, all 4 policies
for pipe, label, rate, cap, title, cmax, lmax, lb in [
    ("taxi3", "NYC taxi", "89.1k", "127.3k", "NYC taxi: throughput ties; timeout and batchadapt cut p99 by ~20%, busy raises it 85%", 175, 255, ()),
    ("skew", "Skewed keyBy", "96.5k", "137.9k", "Skewed keyBy: batchadapt and timeout handle 13% more load; every controller cuts p99 by 67-74%", 215, 260, ("busy",)),
    ("join", "Two-stream join", "13.7k", "19.6k", "Two-stream join: controllers cut p50 and p99 by more than half, at up to 14% less max throughput", 25, 650, ())]:
    cap_d = per_policy(f"experiments/final-{pipe}/capacity_runs.csv", "capacity_rps")
    lat_d = per_policy(f"experiments/final-{pipe}/latency_runs.csv", "p99_ms")
    p50_d = per_policy(f"experiments/final-{pipe}/latency_runs.csv", "p50_ms")
    n = len(lat_d["static"])
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(14, 6.8), gridspec_kw={"width_ratios": [1, 1.25]})
    bars(a1, cap_d, P4, scale=1e-3, fmt="{:.0f}k" if cmax > 50 else "{:.1f}k", base="static", short=True, lb=lb, fs=14)
    a1.set_ylabel("max throughput (k events/s)"); a1.set_ylim(0, cmax)
    a1.set_title("Max throughput (higher is better)", loc="left", fontsize=17, color=TXT)
    dual(a2, p50_d, lat_d, P4, lmax)
    a2.set_ylabel("end-to-end latency (ms)"); a2.set_ylim(0, lmax)
    a2.set_title(f"Latency at {rate} events/s (lower is better)", loc="left", fontsize=17, color=TXT)
    for a in (a1, a2): a.tick_params(axis="x", labelsize=14)
    fig.suptitle(title, x=0.01, ha="left", fontsize=18, fontweight="bold", color=TXT)
    extra = " ≥ = lower bound (every ramp step passed)." if lb else ""
    b = note(fig, [f"% = change of the mean vs static, for that metric. Latency input fixed at 70% of static's max ({cap} events/s). "
                   f"{n} runs per policy, bar = mean, dot = one run.{extra} Method: see appendix."], width=140)
    fig.tight_layout(rect=(0, b, 1, 1)); fig.savefig(f"{OUT}/4_pipeline_{pipe.replace('3','')}.png"); plt.close(fig)
print("done", sorted(os.listdir(OUT)))
