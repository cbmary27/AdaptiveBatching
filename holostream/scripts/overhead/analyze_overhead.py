#!/usr/bin/env python3
"""Overhead of runtime batch size changes: tables and figures.

Reads the run folders that scripts/overhead/overhead.sh wrote and compares
every dynamic run with the static runs at the same batch size.

Usage:   python3 scripts/overhead/analyze_overhead.py ~/results/overhead [--settle 10]
Needs:   numpy and matplotlib (pip install matplotlib; numpy comes with it)
Writes:  <results>/analysis/
           summary.md      the tables below, readable
           runs.csv        one row per run: records, latency, throughput, backpressure, busy time
           overhead.csv    one row per dynamic phase: dynamic vs static, in % and ms
           timelines.png   each dynamic run over time, next to what the static runs give
           overhead.png    p50 and p99 change per phase, in %
           static.png      the static runs (and the pre-sizer baseline, if run)

How the comparison works
  * Only the measured part of a run counts: from the end of the warm-up
    (warmup_s after the producer started) to the end of producing.
  * A dynamic run is cut into phases at its size changes. A phase that starts
    with a change skips its first --settle seconds (default 10), so the phase
    numbers are the new steady state; the seconds right after the change are
    reported separately as the transition.
  * The reference for a phase is what the static runs give at the size(s)
    used in that phase, weighted by the time spent at each size. For a phase
    with one size this is simply the static run at that size. For the
    continuous case (8, 32, 128, 32 KB, ...) it is a mix of a quarter
    static-8, half static-32 and a quarter static-128.
  * Overhead % = (dynamic - reference) / reference. Positive = slower.
  * Transition = seconds after a change until the per-second p50 is back in
    the range the static run at the new size normally stays in (its 5th to
    95th percentile of per-second p50), for 3 seconds in a row.
  * Mechanism overhead = static-32 (current build) vs baseline-32 (the build
    from before the batch size work), if baseline-32 was run.
  * Repetitions of the same case are pooled.
"""
import argparse
import csv
import gzip
import os
import re
import sqlite3
import sys
from collections import defaultdict
from datetime import datetime

import numpy as np

STATIC_CASES = {"static-8": 8192, "static-32": 32768, "static-128": 131072}
DYNAMIC_CASES = ["increase", "decrease", "sudden", "continuous"]
CASE_ORDER = ["baseline-32", "static-8", "static-32", "static-128"] + DYNAMIC_CASES
BLUE, ORANGE, INK, MUTED, GRID = "#2a78d6", "#eb6834", "#0b0b0b", "#52514e", "#e4e3df"


def kb(n):
    return f"{n // 1024} KB"


# ---------------------------------------------------------------------------
# Reading one run
# ---------------------------------------------------------------------------

def read_run_txt(run_dir):
    info = {}
    with open(os.path.join(run_dir, "run.txt")) as f:
        for line in f:
            if "=" in line:
                key, value = line.rstrip("\n").split("=", 1)
                info[key] = value
    return info


def parse_schedule(text):
    """'0:8192,140:32768' -> [(0.0, 8192), (140.0, 32768)]"""
    steps = []
    for entry in text.split(","):
        t, b = entry.split(":")
        steps.append((float(t), int(b)))
    return steps


def read_latencies(run_dir, t0_ms):
    """(time after time 0 in s, latency in ms) for every record at the sink."""
    path = os.path.join(run_dir, "sink_latency.csv.gz")
    opener = gzip.open if os.path.exists(path) else open
    if not os.path.exists(path):
        path = os.path.join(run_dir, "sink_latency.csv")
    with opener(path, "rt") as f:
        data = np.loadtxt(f, delimiter=",", skiprows=1, dtype=np.int64, ndmin=2)
    t = (data[:, 0] - t0_ms) / 1000.0
    lat = data[:, 1] / 1000.0
    return t, lat


DB_TIME = re.compile(r"(\S+[ T][\d:]+)(?:\.(\d+))?(.*)")


def parse_db_time(text):
    date_time, frac, zone = DB_TIME.match(text).groups()
    frac = (frac or "0")[:6].ljust(6, "0")
    return datetime.fromisoformat(f"{date_time}.{frac}{zone}").timestamp()


def read_metrics(run_dir, start_s, end_s):
    """Average of a few HoloStream metrics over [start_s, end_s] (Unix s)."""
    db = os.path.join(run_dir, "data", "metricDB", "metricCollector.db")
    if not os.path.exists(db):
        return {}
    wanted = {
        "BackpressureRate": "backpressure_pct",
        "IdleRate": "idle_pct",
        "Batch.BytesPerBatch": "bytes_per_batch",
        "Batch.RecordsPerBatch": "records_per_batch",
        "InputRate": "input_rate",
    }
    values = defaultdict(list)
    with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as conn:
        query = "SELECT operator_id, timestamp, metric_type, metric_value FROM metrics"
        for task, ts, metric, value in conn.execute(query):
            if metric not in wanted or value is None or value < 0:
                continue
            if start_s <= parse_db_time(ts) <= end_s:
                values[(task.split(":")[0], wanted[metric])].append(value)
    out = {}
    for (operator, column), vals in values.items():
        mean = float(np.mean(vals))
        if column in ("backpressure_pct", "idle_pct"):
            mean *= 100
        out[f"{operator}_{column}"] = mean
    return out


class Run:
    def __init__(self, run_dir):
        self.dir = run_dir
        self.info = read_run_txt(run_dir)
        self.case = self.info["case"]
        self.rep = int(self.info["rep"])
        self.ok = self.info.get("status") == "ok"
        self.warmup = float(self.info["warmup_s"])
        self.measure = float(self.info["measure_s"])
        self.end = self.warmup + self.measure
        self.t0_ms = int(self.info["t0_ms"])
        self.schedule = parse_schedule(self.info["schedule"])
        self.sent = int(self.info.get("records_sent") or 0)
        self.delivered = int(self.info.get("records_delivered") or 0)
        self.t, self.lat = read_latencies(run_dir, self.t0_ms) if self.ok else (None, None)

    def window(self, start, end):
        mask = (self.t >= start) & (self.t < end)
        return self.lat[mask]

    def per_second_p50(self):
        """Per-second p50 latency: (second after time 0, p50 ms)."""
        sec = np.floor(self.t).astype(int)
        # The last second after producing stops only holds the leftover
        # records flushed by the timeout, so it is left out
        keep = (sec >= 0) & (sec < self.end)
        sec, lat = sec[keep], self.lat[keep]
        order = np.argsort(sec, kind="stable")
        sec, lat = sec[order], lat[order]
        bounds = np.flatnonzero(np.diff(sec)) + 1
        secs = sec[np.r_[0, bounds]] if len(sec) else np.array([], dtype=int)
        p50 = np.array([np.median(chunk) for chunk in np.split(lat, bounds)]) if len(sec) else np.array([])
        p99 = np.array([np.percentile(chunk, 99) for chunk in np.split(lat, bounds)]) if len(sec) else np.array([])
        return secs, p50, p99

    def size_at(self, t):
        size = self.schedule[0][1]
        for at, b in self.schedule:
            if at <= t:
                size = b
        return size


# ---------------------------------------------------------------------------
# Statistics
# ---------------------------------------------------------------------------

def weighted_stats(parts):
    """parts: list of (latency array, weight). p50/p99/mean of the mixture in
    which each array contributes `weight` of the total, whatever its length."""
    parts = [(a, w) for a, w in parts if len(a) and w > 0]
    if not parts:
        return None
    values = np.concatenate([a for a, _ in parts])
    weights = np.concatenate([np.full(len(a), w / len(a)) for a, w in parts])
    order = np.argsort(values)
    values, weights = values[order], weights[order]
    cum = np.cumsum(weights) / weights.sum()

    def q(p):
        return float(values[min(np.searchsorted(cum, p), len(values) - 1)])

    return {"p50": q(0.50), "p99": q(0.99), "mean": float(np.sum(values * weights) / weights.sum())}


def pct(new, ref):
    return 100.0 * (new - ref) / ref if ref else float("nan")


def time_at_sizes(schedule, start, end):
    """Seconds spent at each size between start and end."""
    out = defaultdict(float)
    edges = [at for at, _ in schedule] + [float("inf")]
    for i, (at, size) in enumerate(schedule):
        lo, hi = max(at, start), min(edges[i + 1], end)
        if hi > lo:
            out[size] += hi - lo
    return out


def phases_of(run, settle):
    """Measured phases of a dynamic run: (label, start, end, sizes in phase).
    The continuous case is one phase (it never settles)."""
    if run.case == "continuous":
        return [("whole run", run.warmup, run.end)]
    out = []
    edges = [at for at, _ in run.schedule] + [run.end]
    for i, (at, size) in enumerate(run.schedule):
        lo, hi = max(at, run.warmup), min(edges[i + 1], run.end)
        if at > 0:
            lo = max(lo, at + settle)
        if hi - lo >= 5:
            out.append((f"{kb(size)} ({int(lo)}-{int(hi)} s)", lo, hi))
    return out


# ---------------------------------------------------------------------------
# Analysis
# ---------------------------------------------------------------------------

def load_runs(folder):
    runs = []
    for name in sorted(os.listdir(folder)):
        path = os.path.join(folder, name)
        if not os.path.isfile(os.path.join(path, "run.txt")):
            continue
        try:
            run = Run(path)
        except Exception as e:  # a broken folder should not stop the rest
            print(f"  {name}: skipped ({e})")
            continue
        if not run.ok:
            print(f"  {name}: skipped ({run.info.get('status', 'no status')})")
            continue
        runs.append(run)
    return runs


def run_rows(runs):
    rows = []
    for r in runs:
        lat = r.window(r.warmup, r.end)
        row = {
            "case": r.case, "rep": r.rep,
            "records_sent": r.sent, "records_delivered": r.delivered,
            "all_delivered": r.sent == r.delivered,
            "p50_ms": np.median(lat), "p99_ms": np.percentile(lat, 99), "mean_ms": np.mean(lat),
            "sink_throughput": len(lat) / r.measure,
        }
        start = r.t0_ms / 1000 + r.warmup
        metrics = read_metrics(r.dir, start, start + r.measure)
        for key in ("source_backpressure_pct", "mapper_idle_pct", "worker_idle_pct",
                    "source_bytes_per_batch", "mapper_bytes_per_batch", "worker_bytes_per_batch"):
            if key in metrics:
                name = key.replace("idle_pct", "busy_pct")
                row[name] = 100 - metrics[key] if "idle" in key else metrics[key]
        rows.append(row)
    return rows


def analyse(runs, settle):
    by_case = defaultdict(list)
    for r in runs:
        by_case[r.case].append(r)

    # Static references, reps pooled
    static_lat = {}
    static_band = {}
    static_p99_band = {}
    for case, size in STATIC_CASES.items():
        if case not in by_case:
            continue
        static_lat[size] = np.concatenate([r.window(r.warmup, r.end) for r in by_case[case]])
        p50s, p99s = [], []
        for r in by_case[case]:
            secs, p50, p99 = r.per_second_p50()
            keep = (secs >= r.warmup) & (secs < r.end)
            p50s.append(p50[keep]); p99s.append(p99[keep])
        p50s, p99s = np.concatenate(p50s), np.concatenate(p99s)
        static_band[size] = (np.percentile(p50s, 5), np.percentile(p50s, 95))
        static_p99_band[size] = np.percentile(p99s, 95)

    phase_rows = []
    for case in DYNAMIC_CASES:
        if case not in by_case:
            continue
        reps = by_case[case]
        first = reps[0]
        for label, lo, hi in phases_of(first, settle):
            sizes = time_at_sizes(first.schedule, lo, hi)
            missing = [s for s in sizes if s not in static_lat]
            if missing:
                print(f"  {case} {label}: no static run at {', '.join(kb(s) for s in missing)}, skipped")
                continue
            dyn_lat = np.concatenate([r.window(lo, hi) for r in reps])
            dyn = {"p50": np.median(dyn_lat), "p99": np.percentile(dyn_lat, 99), "mean": np.mean(dyn_lat)}
            ref = weighted_stats([(static_lat[s], w) for s, w in sizes.items()])
            throughput = len(dyn_lat) / (hi - lo) / len(reps)
            row = {
                "case": case, "phase": label,
                "sizes": "+".join(kb(s) for s in sorted(sizes)),
                "dynamic_p50_ms": dyn["p50"], "static_p50_ms": ref["p50"],
                "p50_overhead_pct": pct(dyn["p50"], ref["p50"]),
                "dynamic_p99_ms": dyn["p99"], "static_p99_ms": ref["p99"],
                "p99_overhead_pct": pct(dyn["p99"], ref["p99"]),
                "dynamic_mean_ms": dyn["mean"], "static_mean_ms": ref["mean"],
                "mean_overhead_pct": pct(dyn["mean"], ref["mean"]),
                "dynamic_throughput": throughput,
                "transition_s": "", "peak_p99_after_change_ms": "", "static_p99_p95_ms": "",
            }
            # Transition into this phase's size (not for the first phase or continuous)
            change_at = next((at for at, _ in first.schedule if 0 < at <= lo and lo - at <= settle + 0.5), None)
            if case != "continuous" and change_at is not None:
                new_size = first.size_at(change_at)
                trans, peaks = [], []
                for r in reps:
                    secs, p50, p99 = r.per_second_p50()
                    after = secs >= change_at
                    s_after, p50_after, p99_after = secs[after], p50[after], p99[after]
                    lo_band, hi_band = static_band[new_size]
                    inside = (p50_after >= lo_band) & (p50_after <= hi_band)
                    t_back = None
                    for k in range(len(inside) - 2):
                        if inside[k] and inside[k + 1] and inside[k + 2]:
                            t_back = s_after[k] - change_at
                            break
                    trans.append(t_back if t_back is not None else float("nan"))
                    near = s_after < change_at + settle
                    peaks.append(p99_after[near].max() if near.any() else float("nan"))
                row["transition_s"] = float(np.nanmedian(trans)) if not all(np.isnan(trans)) else "never"
                row["peak_p99_after_change_ms"] = float(np.nanmedian(peaks))
                row["static_p99_p95_ms"] = float(static_p99_band[new_size])
            phase_rows.append(row)

    mechanism = None
    if "baseline-32" in by_case and 32768 in static_lat:
        base = np.concatenate([r.window(r.warmup, r.end) for r in by_case["baseline-32"]])
        new = static_lat[32768]
        mechanism = {
            "baseline_p50_ms": np.median(base), "static32_p50_ms": np.median(new),
            "p50_overhead_pct": pct(np.median(new), np.median(base)),
            "baseline_p99_ms": np.percentile(base, 99), "static32_p99_ms": np.percentile(new, 99),
            "p99_overhead_pct": pct(np.percentile(new, 99), np.percentile(base, 99)),
            "baseline_mean_ms": np.mean(base), "static32_mean_ms": np.mean(new),
            "mean_overhead_pct": pct(np.mean(new), np.mean(base)),
        }
    return by_case, phase_rows, mechanism, static_lat


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

def fmt(v, digits=1):
    if isinstance(v, (float, np.floating)):
        return "n/a" if np.isnan(v) else f"{v:.{digits}f}"
    return str(v)


def write_csv(path, rows):
    if not rows:
        return
    keys = []
    for row in rows:
        keys += [k for k in row if k not in keys]
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        for row in rows:
            w.writerow({k: fmt(v, 3) if isinstance(v, (float, np.floating)) else v for k, v in row.items()})


def dash(v):
    return "-" if v == "" else v


def md_table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join(fmt(c) for c in row) + " |" for row in rows]
    return "\n".join(lines)


def write_summary(path, runs, rows, phase_rows, mechanism, settle):
    r0 = runs[0]
    out = [
        "# Overhead of runtime batch size changes (keyBy stateful mapper job)",
        "",
        f"Rate {r0.info['rate']} records/s, timeout {r0.info['timeout']}, "
        f"warm-up {int(r0.warmup)} s, measured {int(r0.measure)} s, "
        f"settle {settle} s after each change. Latency = sink time - creation time "
        "(same machine). Positive overhead = slower than the static runs.",
        "",
        "## Runs",
        "",
        md_table(
            ["case", "rep", "sent", "delivered", "p50 ms", "p99 ms", "mean ms", "rec/s at sink",
             "source backpressure %", "worker busy %"],
            [[r["case"], r["rep"], r["records_sent"], r["records_delivered"], r["p50_ms"], r["p99_ms"],
              r["mean_ms"], r["sink_throughput"], r.get("source_backpressure_pct", float("nan")),
              r.get("worker_busy_pct", float("nan"))] for r in rows],
        ),
        "",
    ]
    lost = [f"{r['case']} rep {r['rep']}" for r in rows if not r["all_delivered"]]
    out.append("Every record sent was delivered in every run." if not lost
               else f"**Sent and delivered differ in: {', '.join(lost)}.**")
    out.append("")
    if mechanism:
        m = mechanism
        out += [
            "## Mechanism overhead (static 32 KB: current build vs build before the batch size work)",
            "",
            md_table(["", "baseline-32", "static-32", "change %"], [
                ["p50 ms", m["baseline_p50_ms"], m["static32_p50_ms"], m["p50_overhead_pct"]],
                ["p99 ms", m["baseline_p99_ms"], m["static32_p99_ms"], m["p99_overhead_pct"]],
                ["mean ms", m["baseline_mean_ms"], m["static32_mean_ms"], m["mean_overhead_pct"]],
            ]),
            "",
        ]
    if phase_rows:
        out += [
            "## Change overhead (each dynamic phase vs the static runs at the same size)",
            "",
            md_table(
                ["case", "phase", "p50 ms dyn / static", "p50 %", "p99 ms dyn / static", "p99 %",
                 "mean %", "transition s", "peak p99 after change ms"],
                [[p["case"], p["phase"], f"{fmt(p['dynamic_p50_ms'])} / {fmt(p['static_p50_ms'])}",
                  p["p50_overhead_pct"], f"{fmt(p['dynamic_p99_ms'])} / {fmt(p['static_p99_ms'])}",
                  p["p99_overhead_pct"], p["mean_overhead_pct"], dash(p["transition_s"]),
                  dash(p["peak_p99_after_change_ms"])] for p in phase_rows],
            ),
            "",
            "The continuous row is compared with a time-weighted mix of the static runs "
            "(a quarter 8 KB, half 32 KB, a quarter 128 KB).",
            "",
        ]
    with open(path, "w") as f:
        f.write("\n".join(out))


def style(ax):
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(MUTED)
    ax.tick_params(colors=MUTED, labelsize=8)


def plot_all(out_dir, by_case, phase_rows, static_lat, settle):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.size": 9, "text.color": INK, "axes.labelcolor": INK,
                         "axes.titlesize": 10, "axes.titleweight": "bold"})

    # Static reference per second, per size: the median of its per-second values
    static_sec = {}
    for case, size in STATIC_CASES.items():
        if case in by_case:
            p50s, p99s = [], []
            for r in by_case[case]:
                secs, p50, p99 = r.per_second_p50()
                keep = (secs >= r.warmup) & (secs < r.end)
                p50s.append(p50[keep]); p99s.append(p99[keep])
            static_sec[size] = (np.median(np.concatenate(p50s)), np.median(np.concatenate(p99s)))

    # 1. Timelines: one column per dynamic case, p50 on top, p99 below
    cases = [c for c in DYNAMIC_CASES if c in by_case]
    if cases:
        fig, axes = plt.subplots(2, len(cases), figsize=(4.2 * len(cases), 6.2), squeeze=False, sharex=True)
        for col, case in enumerate(cases):
            r = by_case[case][0]
            secs, p50, p99 = r.per_second_p50()
            ref_t = np.arange(0, int(r.end) + 1)
            for row, (values, idx, name) in enumerate([(p50, 0, "p50"), (p99, 1, "p99")]):
                ax = axes[row][col]
                style(ax)
                ref = [static_sec.get(r.size_at(t), (np.nan, np.nan))[idx] for t in ref_t]
                ax.plot(ref_t, ref, color=ORANGE, lw=2, drawstyle="steps-post", label="static run at that size")
                ax.plot(secs, values, color=BLUE, lw=1.5, label=f"{case} (rep {r.rep})")
                ax.axvspan(0, r.warmup, color=GRID, alpha=0.6, lw=0)
                for at, size in r.schedule[1:] if case != "continuous" else []:
                    ax.axvline(at, color=MUTED, lw=0.8, ls="--")
                    ax.text(at, 1.0, f" {kb(size)}", transform=ax.get_xaxis_transform(),
                            fontsize=7, color=MUTED, va="top")
                ax.set_ylim(bottom=0)
                if row == 0:
                    ax.set_title(case, loc="left")
                if col == 0:
                    ax.set_ylabel(f"{name} latency per second (ms)")
                if row == 1:
                    ax.set_xlabel("seconds after the producer started (grey = warm-up)")
                ax.set_xlim(0, r.end + 5)
        handles, labels = axes[0][0].get_legend_handles_labels()
        fig.legend(handles, ["static run at the scheduled size", "dynamic run"], loc="upper right",
                   ncol=2, frameon=False, fontsize=8)
        fig.suptitle("Dynamic runs over time vs the static runs at the same size", x=0.01, ha="left",
                     fontweight="bold")
        fig.tight_layout(rect=(0, 0, 1, 0.95))
        fig.savefig(os.path.join(out_dir, "timelines.png"), dpi=150)
        plt.close(fig)

    # 2. Overhead per phase
    if phase_rows:
        labels = [f"{p['case']}: {p['phase']}" for p in phase_rows]
        y = np.arange(len(labels))[::-1]
        fig, axes = plt.subplots(1, 2, figsize=(11, 0.42 * len(labels) + 1.4), sharey=True)
        for ax, key, title in [(axes[0], "p50_overhead_pct", "p50 latency vs static (%)"),
                               (axes[1], "p99_overhead_pct", "p99 latency vs static (%)")]:
            style(ax)
            ax.grid(axis="y", visible=False)
            ax.grid(axis="x", color=GRID, lw=0.8)
            vals = np.array([p[key] for p in phase_rows], dtype=float)
            ax.barh(y, vals, height=0.6, color=BLUE, edgecolor="white", linewidth=2)
            ax.axvline(0, color=INK, lw=1)
            span = max(5.0, np.nanmax(np.abs(vals)) * 1.25)
            ax.set_xlim(-span, span)
            for yi, v in zip(y, vals):
                ax.text(v + (span * 0.02 if v >= 0 else -span * 0.02), yi, f"{v:+.1f}%",
                        va="center", ha="left" if v >= 0 else "right", fontsize=7, color=INK)
            ax.set_title(title, loc="left")
        axes[0].set_yticks(y, labels, fontsize=8)
        fig.suptitle(f"Change overhead per phase (positive = slower; first {settle} s after a change left out)",
                     x=0.01, ha="left", fontweight="bold")
        fig.tight_layout(rect=(0, 0, 1, 0.93))
        fig.savefig(os.path.join(out_dir, "overhead.png"), dpi=150)
        plt.close(fig)

    # 3. Static runs (and baseline)
    statics = [c for c in ["baseline-32", "static-8", "static-32", "static-128"] if c in by_case]
    if statics:
        fig, ax = plt.subplots(figsize=(6.5, 3.6))
        style(ax)
        x = np.arange(len(statics))
        p50 = [np.median(np.concatenate([r.window(r.warmup, r.end) for r in by_case[c]])) for c in statics]
        p99 = [np.percentile(np.concatenate([r.window(r.warmup, r.end) for r in by_case[c]]), 99) for c in statics]
        ax.bar(x - 0.19, p50, 0.36, color=BLUE, label="p50", edgecolor="white", linewidth=2)
        ax.bar(x + 0.19, p99, 0.36, color=ORANGE, label="p99", edgecolor="white", linewidth=2)
        for xi, a, b in zip(x, p50, p99):
            ax.text(xi - 0.19, a, f"{a:.0f}", ha="center", va="bottom", fontsize=7, color=INK)
            ax.text(xi + 0.19, b, f"{b:.0f}", ha="center", va="bottom", fontsize=7, color=INK)
        ax.set_xticks(x, statics)
        ax.set_ylabel("latency (ms)")
        ax.legend(frameon=False, fontsize=8)
        ax.set_title("Static runs (measured part)", loc="left")
        fig.tight_layout()
        fig.savefig(os.path.join(out_dir, "static.png"), dpi=150)
        plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("results", nargs="?", default=os.path.expanduser("~/results/overhead"))
    parser.add_argument("--settle", type=float, default=10, help="seconds left out after each change")
    args = parser.parse_args()

    runs = load_runs(args.results)
    if not runs:
        sys.exit(f"No finished runs (run.txt with status=ok) in {args.results}")
    runs.sort(key=lambda r: (CASE_ORDER.index(r.case) if r.case in CASE_ORDER else 99, r.rep))
    out_dir = os.path.join(args.results, "analysis")
    os.makedirs(out_dir, exist_ok=True)

    rows = run_rows(runs)
    by_case, phase_rows, mechanism, static_lat = analyse(runs, args.settle)
    write_csv(os.path.join(out_dir, "runs.csv"), rows)
    write_csv(os.path.join(out_dir, "overhead.csv"), phase_rows)
    write_summary(os.path.join(out_dir, "summary.md"), runs, rows, phase_rows, mechanism, args.settle)
    try:
        plot_all(out_dir, by_case, phase_rows, static_lat, args.settle)
    except ImportError:
        print("matplotlib is missing (pip install matplotlib): tables written, no figures")
    print(open(os.path.join(out_dir, "summary.md")).read())
    print(f"\nWrote {out_dir}/")


if __name__ == "__main__":
    main()
