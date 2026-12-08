#!/usr/bin/env python3
"""Team 8: read the logs of benchmark runs and judge / summarize them.

Used by bench.py (as a module) and on its own:

    python3 scripts/experiments/analyze.py report results/experiments/<name>
    python3 scripts/experiments/analyze.py run    results/experiments/<name>/runs/<...>/<run>

Inputs of one run folder (written by run_once.sh):
    sink.csv       [SINK] lines: unix_ms,count_in_window,total,p50_ms,p99_ms,max_ms
    sinkhist.txt   [SINKHIST] lines: unix_ms bucket:count,...  (2% latency buckets)
    producer.log   [PHASE] lines: start/end time, target and achieved rate
    check.txt      [CHECK] lines of the taxi sink (correctness), if any

Only the Python standard library is needed; matplotlib is optional (plots).
"""

import csv
import glob
import json
import math
import os
import re
import statistics
import sys
import time

HIST_BASE = 1.02  # same as benchkit.HistBase


# --------------------------------------------------------------------------
# Reading one run
# --------------------------------------------------------------------------

SINK_RE = re.compile(r"\[SINK\] (\d+),(\d+),(\d+),([\d.]+),([\d.]+),([\d.]+)")
HIST_RE = re.compile(r"\[SINKHIST\] (\d+) (\S+)")
PHASE_START_RE = re.compile(r"\[PHASE\] (\d+)/(\d+) start unix_ms=(\d+) rate=([\d.]+)")
PHASE_END_RE = re.compile(
    r"\[PHASE\] (\d+)/(\d+) end unix_ms=(\d+) rate=([\d.]+) sent=(\d+) achieved=([\d.]+)")
GOLOG_TS_RE = re.compile(r"^(\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2})")


def _worker_lines(run_dir, marker):
    for path in sorted(glob.glob(os.path.join(run_dir, "worker_*.log"))):
        with open(path, errors="replace") as f:
            for line in f:
                if marker in line:
                    yield line


def read_sink(run_dir):
    """Per-second sink rows: dicts with ts (unix ms), count, total, p50, p99, max.
    Reads sink.csv, or the worker logs while the run is still going."""
    rows = []
    path = os.path.join(run_dir, "sink.csv")
    if os.path.exists(path):
        lines = ("[SINK] " + l for l in open(path))
    else:
        lines = _worker_lines(run_dir, "[SINK]")
    for line in lines:
        m = SINK_RE.search(line)
        if m:
            ts, c, tot = (int(m.group(i)) for i in (1, 2, 3))
            p50, p99, mx = (float(m.group(i)) for i in (4, 5, 6))
            rows.append(dict(ts=ts, count=c, total=tot, p50=p50, p99=p99, max=mx))
    rows.sort(key=lambda r: r["ts"])
    return rows


def read_hist(run_dir):
    """Per-second histograms: list of (ts, {bucket: count})."""
    out = []
    path = os.path.join(run_dir, "sinkhist.txt")
    if os.path.exists(path):
        lines = ("[SINKHIST] " + l for l in open(path))
    else:
        lines = _worker_lines(run_dir, "[SINKHIST]")
    for line in lines:
        m = HIST_RE.search(line)
        if not m:
            continue
        h = {}
        for pair in m.group(2).split(","):
            b, c = pair.split(":")
            h[int(b)] = h.get(int(b), 0) + int(c)
        out.append((int(m.group(1)), h))
    out.sort(key=lambda x: x[0])
    return out


def read_phases(run_dir):
    """Producer phases: list of dicts i, start, end (unix ms, end None while
    running), rate, sent, achieved."""
    phases = {}
    path = os.path.join(run_dir, "producer.log")
    if not os.path.exists(path):
        return []
    for line in open(path, errors="replace"):
        m = PHASE_START_RE.search(line)
        if m:
            i = int(m.group(1))
            phases[i] = dict(i=i, start=int(m.group(3)), end=None, rate=float(m.group(4)),
                             sent=None, achieved=None)
            continue
        m = PHASE_END_RE.search(line)
        if m and int(m.group(1)) in phases:
            p = phases[int(m.group(1))]
            p.update(end=int(m.group(3)), sent=int(m.group(5)), achieved=float(m.group(6)))
    return [phases[i] for i in sorted(phases)]


def read_check(run_dir):
    """Taxi correctness check: (violations, records) of the last [CHECK]
    summary, or None if the pipeline has no check."""
    path = os.path.join(run_dir, "check.txt")
    if not os.path.exists(path):
        return None
    last = None
    individual = 0
    for line in open(path):
        m = re.search(r"records (\d+), routes \d+, violations (\d+)", line)
        if m:
            last = (int(m.group(2)), int(m.group(1)))
        elif (m := re.search(r"records=(\d+) violations=(\d+) checksum=", line)):
            last = (int(m.group(2)), int(m.group(1)))
        elif "expected count" in line:
            individual += 1
    if last is None:
        return (individual, 0) if individual else None
    return (max(last[0], individual), last[1])


def read_size_changes(run_dir, size_regex):
    """Batch size changes logged by a policy: list of (unix_s, task, size),
    task = "operator" or "operator#k" when several tasks of that operator
    log. Times come from the Go log prefix (1 s resolution, local time)."""
    if not size_regex:
        return []
    rx = re.compile(size_regex)
    out = []
    for path in sorted(glob.glob(os.path.join(run_dir, "worker_*.log"))):
        for line in open(path, errors="replace"):
            m = rx.search(line)
            t = GOLOG_TS_RE.match(line)
            if m and t:
                ts = time.mktime(time.strptime(t.group(1), "%Y/%m/%d %H:%M:%S"))
                out.append((ts, m.group("op"), int(m.group("size")), os.path.basename(path)))
    files = {}
    for _, op, _, f in out:
        files.setdefault(op, [])
        if f not in files[op]:
            files[op].append(f)
    return sorted((ts, op if len(files[op]) == 1 else "%s#%d" % (op, files[op].index(f) + 1), size)
                  for ts, op, size, f in out)


# --------------------------------------------------------------------------
# Judging a window
# --------------------------------------------------------------------------

DEFAULT_JUDGE = dict(
    tolerance=0.05,        # sink rate may be this much below the expected rate
    growth_abs_ms=200.0,   # p50 may grow this much over the window ...
    growth_rel=0.5,        # ... or this fraction of the window's median p50
    latency_cap_ms=2000.0,  # median p50 above this = not healthy
    producer_min=0.97,     # producer must reach this fraction of its target
)


def _slope(xs, ys):
    n = len(xs)
    if n < 2:
        return 0.0
    mx, my = sum(xs) / n, sum(ys) / n
    den = sum((x - mx) ** 2 for x in xs)
    if den == 0:
        return 0.0
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / den


def judge_window(sink, t0, t1, in_rate, selectivity, judge=None):
    """Did the pipeline keep up with in_rate records/s between t0 and t1
    (unix ms)? Returns a dict with the numbers and verdict pass/fail.

    Keeps up = (1) the sink receives at least (1 - tolerance) of what it
    should (in_rate x selectivity), (2) the latency is not growing (a growing
    p50 means a queue is building up somewhere), (3) the median p50 is below
    the latency cap."""
    j = dict(DEFAULT_JUDGE, **(judge or {}))
    rows = [r for r in sink if t0 < r["ts"] <= t1]
    secs = (t1 - t0) / 1000.0
    res = dict(window_s=round(secs, 1), seconds_with_data=len(rows))
    if secs <= 0 or len(rows) < max(3, secs * 0.5):
        res.update(verdict="fail", reason="sink (almost) silent in the window")
        return res
    out_rate = sum(r["count"] for r in rows) / secs
    expected = in_rate * selectivity
    p50s = [r["p50"] for r in rows]
    med = statistics.median(p50s)
    growth = _slope([r["ts"] / 1000.0 for r in rows], p50s) * secs
    allowed = max(j["growth_abs_ms"], j["growth_rel"] * med)
    res.update(out_rate=round(out_rate, 1), expected_rate=round(expected, 1),
               keep_up_ratio=round(out_rate / expected, 4) if expected else None,
               p50_median_ms=round(med, 2), p50_growth_ms=round(growth, 1),
               p50_growth_allowed_ms=round(allowed, 1))
    reasons = []
    if out_rate < (1 - j["tolerance"]) * expected:
        reasons.append("sink rate %.0f < %.0f%% of expected %.0f" % (
            out_rate, 100 * (1 - j["tolerance"]), expected))
    if growth > allowed:
        reasons.append("p50 grew %.0f ms (allowed %.0f)" % (growth, allowed))
    if med > j["latency_cap_ms"]:
        reasons.append("median p50 %.0f ms > cap %.0f" % (med, j["latency_cap_ms"]))
    res["verdict"] = "fail" if reasons else "pass"
    res["reason"] = "; ".join(reasons)
    return res


def judge_phase(sink, phase, selectivity, settle_s, judge=None):
    """Judge one producer phase, skipping its first settle_s seconds."""
    j = dict(DEFAULT_JUDGE, **(judge or {}))
    t0 = phase["start"] + settle_s * 1000
    res = judge_window(sink, t0, phase["end"], phase["achieved"] or phase["rate"], selectivity, judge)
    res.update(rate=phase["rate"], achieved=phase["achieved"])
    if phase["achieved"] is not None and phase["achieved"] < j["producer_min"] * phase["rate"]:
        res["verdict"] = "invalid"
        res["reason"] = "producer reached only %.0f of %.0f rec/s (producer is the bottleneck)" % (
            phase["achieved"], phase["rate"])
    return res


def latency_stats(hist, t0, t1):
    """Exact-to-2% latency percentiles (ms) of all records that reached the
    sink between t0 and t1 (unix ms), from the merged histograms."""
    merged = {}
    for ts, h in hist:
        if t0 < ts <= t1:
            for b, c in h.items():
                merged[b] = merged.get(b, 0) + c
    n = sum(merged.values())
    if n == 0:
        return dict(count=0)

    def value_ms(b):  # bucket middle (geometric), us -> ms
        return HIST_BASE ** (b + 0.5) / 1000.0

    keys = sorted(merged)
    out = dict(count=n, approx=False, mean_ms=round(sum(value_ms(b) * merged[b] for b in keys) / n, 2))
    for name, q in (("p50_ms", 0.50), ("p95_ms", 0.95), ("p99_ms", 0.99), ("p999_ms", 0.999)):
        target, acc = q * n, 0
        for b in keys:
            acc += merged[b]
            if acc >= target:
                out[name] = round(value_ms(b), 2)
                break
    out["max_ms"] = round(value_ms(keys[-1]), 2)
    return out


def latency_stats_approx(sink, t0, t1):
    """Fallback for a sink that logs no [SINKHIST] lines (it does not use
    benchkit.LatencySink): weighted by records per second, the median of the
    per-second p50s and of the per-second p99s. Not the true window p99 (a
    short spike counts for only one second), so reports mark it approx."""
    rows = [r for r in sink if t0 < r["ts"] <= t1 and r["count"] > 0]
    n = sum(r["count"] for r in rows)
    if n == 0:
        return dict(count=0)

    def wmedian(key):
        acc = 0
        for r in sorted(rows, key=lambda r: r[key]):
            acc += r["count"]
            if acc >= n / 2:
                return round(r[key], 2)

    return dict(count=n, approx=True, p50_ms=wmedian("p50"), p99_ms=wmedian("p99"),
                mean_ms=round(sum(r["p50"] * r["count"] for r in rows) / n, 2),
                max_ms=round(max(r["max"] for r in rows), 2))


# --------------------------------------------------------------------------
# Experiment report
# --------------------------------------------------------------------------

def _mean_std(vals):
    vals = [v for v in vals if v is not None and not (isinstance(v, float) and math.isnan(v))]
    if not vals:
        return None, None, 0
    m = statistics.mean(vals)
    s = statistics.stdev(vals) if len(vals) > 1 else 0.0
    return m, s, len(vals)


def _fmt(m, s, digits=0):
    if m is None:
        return "n/a"
    f = "%%.%df" % digits
    return (f + " ± " + f) % (m, s)


def _delta(m, base):
    if m is None or not base:
        return ""
    return "%+.1f%%" % (100.0 * (m - base) / base)


def _overlap(a, b):
    """min..max ranges of two lists overlap?"""
    return bool(a and b) and min(a) <= max(b) and min(b) <= max(a)


def load_results(exp_dir):
    res = []
    for path in sorted(glob.glob(os.path.join(exp_dir, "runs", "*", "*", "*", "result.json"))):
        with open(path) as f:
            res.append(json.load(f))
    return res


def report(exp_dir):
    """Write summary.md, capacity_runs.csv, latency_runs.csv (and plots if
    matplotlib is installed) into exp_dir. Returns the summary text."""
    with open(os.path.join(exp_dir, "experiment.json")) as f:
        exp = json.load(f)
    results = load_results(exp_dir)
    baseline = exp["baseline"]
    policies = [baseline] + [p for p in exp["policies"] if p != baseline]

    cap = [r for r in results if r["stage"] == "capacity-fine"]
    lat = [r for r in results if r["stage"] == "latency"]

    # CSVs: one row per run
    with open(os.path.join(exp_dir, "capacity_runs.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["policy", "rep", "status", "capacity_rps", "lower_bound", "run_dir"])
        for r in cap:
            w.writerow([r["policy"], r["rep"], r["status"], r.get("capacity"), r.get("capacity_lower_bound"), r["run_dir"]])
    with open(os.path.join(exp_dir, "latency_runs.csv"), "w", newline="") as f:
        w = csv.writer(f)
        cols = ["p50_ms", "p95_ms", "p99_ms", "p999_ms", "mean_ms", "max_ms", "count"]
        w.writerow(["policy", "rep", "status", "rate_rps", "sustained", "out_rate", "delivered_ratio",
                    "check_violations"] + cols + ["run_dir"])
        for r in lat:
            s = r.get("latency", {})
            w.writerow([r["policy"], r["rep"], r["status"], r.get("rate"), r.get("sustained"),
                        r.get("judge", {}).get("out_rate"), r.get("delivered_ratio"),
                        r.get("check_violations")] + [s.get(c) for c in cols] + [r["run_dir"]])

    L = []
    L.append("# Experiment `%s`\n" % exp["name"])
    L.append("- **Pipeline:** `%s` (%s)" % (exp["pipeline"], exp["pipeline_description"]))
    L.append("- **Baseline:** `%s`; **policies:** %s" % (
        baseline, ", ".join("`%s`" % p for p in policies[1:]) or "(none)"))
    L.append("- **Setup:** %s, %s" % (
        "local (one machine)" if not exp["nodes"] else "node0 + " + " ".join(exp["nodes"]),
        "; ".join("%s: %s" % (h, d.get("cpu", "?")) for h, d in exp["hardware"]["hosts"].items())))
    L.append("- **Code:** %s" % exp["hardware"].get("git", "?"))
    over = exp.get("config_overrides") or {}
    L.append("- **Config overrides (all policies):** %s" % (
        ", ".join("%s=%s" % kv for kv in over.items()) or "none"))
    L.append("- **Reps:** %d per policy and stage; values are mean ± sample std over the reps\n" % exp["reps"])

    # Capacity
    L.append("## Step 1: maximum sustainable capacity\n")
    L.append("Highest input rate (records/s) at which the sink kept up (≥ %.0f%% of the expected rate, "
             "p50 not growing, median p50 ≤ %.0f ms), from a fine ramp after a coarse search.\n" % (
                 100 * (1 - exp["judge"]["tolerance"]), exp["judge"]["latency_cap_ms"]))
    L.append("| policy | capacity (rec/s) | vs baseline | reps | values |")
    L.append("|---|---|---|---|---|")
    base_cap = None
    capvals = {}
    for p in policies:
        vals = [r.get("capacity") for r in cap if r["policy"] == p and r["status"] == "ok"]
        vals = [v for v in vals if v is not None]
        capvals[p] = vals
        m, s, n = _mean_std(vals)
        if p == baseline:
            base_cap = m
        lb = any(r.get("capacity_lower_bound") for r in cap if r["policy"] == p)
        L.append("| `%s` | %s%s | %s | %d | %s |" % (
            p, _fmt(m, s), " (lower bound)" if lb else "", "" if p == baseline else _delta(m, base_cap), n,
            ", ".join("%.0f" % v for v in vals)))
    for p in policies[1:]:
        if capvals.get(p) and capvals.get(baseline):
            L.append("\n- `%s` vs baseline: %s" % (p, "ranges of the reps **overlap**, so no clear difference"
                                                  if _overlap(capvals[p], capvals[baseline]) else
                                                  "ranges of the reps do not overlap"))
    L.append("")

    # Latency
    L.append("## Step 2: latency at a healthy rate\n")
    rate = exp.get("latency_rate")
    if rate:
        L.append("Constant input of **%.0f records/s** = %.0f%% of the baseline's mean capacity, %d s warm-up, "
                 "%d s measured. Percentiles over every record of the measured window (2%% histogram buckets).\n" % (
                     rate, 100 * exp["healthy_fraction"], exp["warmup_secs"], exp["measure_secs"]))
    L.append("| policy | p50 ms | p95 ms | p99 ms | mean ms | p99 vs baseline | reps | sustained | correctness |")
    L.append("|---|---|---|---|---|---|---|---|---|")
    base = {}
    latvals = {}
    for p in policies:
        rs = [r for r in lat if r["policy"] == p and r["status"] == "ok"]
        stats = {}
        for c in ("p50_ms", "p95_ms", "p99_ms", "mean_ms"):
            stats[c] = _mean_std([r["latency"].get(c) for r in rs])
        latvals[p] = [r["latency"].get("p99_ms") for r in rs]
        if p == baseline:
            base = {c: stats[c][0] for c in stats}
        sus = "%d/%d" % (sum(1 for r in rs if r.get("sustained")), len(rs))
        viol = [r.get("check_violations") for r in rs if r.get("check_violations") is not None]
        corr = "n/a" if not viol else ("0 violations" if sum(viol) == 0 else "%d violations" % sum(viol))
        L.append("| `%s` | %s | %s | %s | %s | %s | %d | %s | %s |" % (
            p, _fmt(*stats["p50_ms"][:2], digits=1), _fmt(*stats["p95_ms"][:2], digits=1),
            _fmt(*stats["p99_ms"][:2], digits=1), _fmt(*stats["mean_ms"][:2], digits=1),
            "" if p == baseline else _delta(stats["p99_ms"][0], base.get("p99_ms")),
            stats["p50_ms"][2], sus, corr))
    for p in policies:
        rs = [r for r in lat if r["policy"] == p and r["status"] == "ok"]
        bad = [r for r in rs if not r.get("sustained")]
        if bad:
            L.append("\n- **`%s`: %d of %d runs did not keep up at this rate** (rep %s); their latency is in "
                     "the mean. Medians over the reps: p50 %.1f ms, p99 %.1f ms. Look at those runs before "
                     "trusting the mean, or lower `--healthy`." % (
                         p, len(bad), len(rs), ", ".join(str(r["rep"]) for r in bad),
                         statistics.median(r["latency"]["p50_ms"] for r in rs),
                         statistics.median(r["latency"]["p99_ms"] for r in rs)))
    for p in policies[1:]:
        if latvals.get(p) and latvals.get(baseline):
            L.append("\n- `%s` vs baseline (p99): %s" % (p, "ranges of the reps **overlap**, so no clear difference"
                                                         if _overlap(latvals[p], latvals[baseline]) else
                                                         "ranges of the reps do not overlap"))

    if any(r.get("latency", {}).get("approx") for r in lat):
        L.append("\n- **Approximate latencies:** this pipeline's sink logs no `[SINKHIST]` histograms (it does not "
                 "use `benchkit.LatencySink`), so p50/p99 are the record-weighted medians of the per-second values, "
                 "and p95/p99.9 are missing. Switch the sink to `benchkit.NewLatencySink()` for exact percentiles.")

    failed = [r for r in results if r["status"] != "ok"]
    if failed:
        L.append("\n## Failed runs (not counted)\n")
        for r in failed:
            L.append("- `%s`: %s" % (r["run_dir"], r["status"]))
    L.append("\nRaw numbers: `capacity_runs.csv`, `latency_runs.csv`. Each run folder has its logs, "
             "`config.yaml`, `env.txt` and `result.json`.")

    plots = make_plots(exp_dir, exp, policies, cap, lat)
    if plots:
        L.append("\n## Figures\n")
        for p in plots:
            L.append("![%s](%s)" % (p, p))
    text = "\n".join(L) + "\n"
    with open(os.path.join(exp_dir, "summary.md"), "w") as f:
        f.write(text)
    return text


def make_plots(exp_dir, exp, policies, cap, lat):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return []
    made = []
    colors = ["#4c72b0", "#dd8452", "#55a868", "#c44e52", "#8172b3"]

    # capacity: bars = mean, error = std, dots = reps
    fig, ax = plt.subplots(figsize=(1.6 + 1.4 * len(policies), 3.6))
    for i, p in enumerate(policies):
        vals = [r["capacity"] for r in cap if r["policy"] == p and r["status"] == "ok" and r.get("capacity")]
        if not vals:
            continue
        m, s, _ = _mean_std(vals)
        ax.bar(i, m, yerr=s, color=colors[i % len(colors)], capsize=6, alpha=0.85)
        ax.scatter([i] * len(vals), vals, color="black", s=12, zorder=3)
    ax.set_xticks(range(len(policies)), policies)
    ax.set_ylabel("max sustainable input (records/s)")
    ax.set_title("Capacity, %s" % exp["pipeline"])
    fig.tight_layout()
    fig.savefig(os.path.join(exp_dir, "capacity.png"), dpi=130)
    plt.close(fig)
    made.append("capacity.png")

    # latency: grouped bars p50 / p99
    if lat:
        fig, ax = plt.subplots(figsize=(2 + 1.8 * len(policies), 3.6))
        width = 0.38
        for k, (col, label) in enumerate((("p50_ms", "p50"), ("p99_ms", "p99"))):
            for i, p in enumerate(policies):
                vals = [r["latency"].get(col) for r in lat if r["policy"] == p and r["status"] == "ok"]
                vals = [v for v in vals if v is not None]
                if not vals:
                    continue
                m, s, _ = _mean_std(vals)
                x = i + (k - 0.5) * width
                ax.bar(x, m, width, yerr=s, capsize=4, color=colors[i % len(colors)],
                       alpha=0.55 if k == 0 else 0.95, hatch="" if k == 0 else "//")
                ax.scatter([x] * len(vals), vals, color="black", s=10, zorder=3)
        ax.set_xticks(range(len(policies)), policies)
        ax.set_ylabel("end-to-end latency (ms)")
        ax.set_title("Latency at %.0f rec/s (light = p50, hatched = p99)" % (exp.get("latency_rate") or 0))
        fig.tight_layout()
        fig.savefig(os.path.join(exp_dir, "latency.png"), dpi=130)
        plt.close(fig)
        made.append("latency.png")

        # timeline of rep 1 of each policy
        fig, ax = plt.subplots(figsize=(8, 3.6))
        for i, p in enumerate(policies):
            rs = [r for r in lat if r["policy"] == p and r["status"] == "ok"]
            if not rs:
                continue
            r = sorted(rs, key=lambda r: r["rep"])[0]
            run_dir = os.path.join(exp_dir, r["run_dir"])
            phases = read_phases(run_dir)
            if not phases:
                continue
            t0 = phases[0]["start"]  # the load starts (priming records come before)
            sink = [x for x in read_sink(run_dir) if x["ts"] > t0]
            if not sink:
                continue
            ax.plot([(x["ts"] - t0) / 1000 for x in sink], [x["p50"] for x in sink],
                    color=colors[i % len(colors)], label="%s p50" % p)
            ax.plot([(x["ts"] - t0) / 1000 for x in sink], [x["p99"] for x in sink],
                    color=colors[i % len(colors)], ls=":", label="%s p99" % p)
        ax.axvline(exp["warmup_secs"], color="grey", lw=0.8)
        ax.set_xlabel("seconds since the load started (grey line: end of warm-up)")
        ax.set_ylabel("latency per second (ms)")
        ax.set_yscale("log")
        ax.legend(fontsize=7, ncol=2)
        fig.tight_layout()
        fig.savefig(os.path.join(exp_dir, "latency_timeline.png"), dpi=130)
        plt.close(fig)
        made.append("latency_timeline.png")

        # batch size changes of each policy that logs them (latency rep 1)
        for i, p in enumerate(policies):
            pol_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "policies",
                                    p.split(":")[0] + ".env")
            size_re = _env_value(pol_file, "SIZE_LOG")
            rs = sorted([r for r in lat if r["policy"] == p and r["status"] == "ok"], key=lambda r: r["rep"])
            if not size_re or not rs:
                continue
            run_dir = os.path.join(exp_dir, rs[0]["run_dir"])
            phases = read_phases(run_dir)
            changes = read_size_changes(run_dir, size_re)
            if not phases or not changes:
                continue
            t0 = phases[0]["start"] / 1000.0
            t_end = (phases[-1]["end"] or phases[-1]["start"]) / 1000.0 - t0
            fig, ax = plt.subplots(figsize=(8, 3.4))
            for op in sorted({c[1] for c in changes}):
                pts = [(max(c[0] - t0, 0), c[2] / 1024.0) for c in changes if c[1] == op]
                pts.append((t_end, pts[-1][1]))  # hold the last size to the end of the load
                ax.step([x for x, _ in pts], [y for _, y in pts], where="post", label=op)
            ax.axvline(exp["warmup_secs"], color="grey", lw=0.8)
            ax.set_xlabel("seconds since the load started (1 s resolution)")
            ax.set_ylabel("batch size (KB)")
            ax.set_title("%s: batch size per operator at %.0f rec/s (latency rep 1)" % (p, exp.get("latency_rate") or 0))
            ax.legend(fontsize=7)
            fig.tight_layout()
            name = "batch_sizes_%s.png" % re.sub(r"[^A-Za-z0-9._-]", "_", p)
            fig.savefig(os.path.join(exp_dir, name), dpi=130)
            plt.close(fig)
            made.append(name)
    return made


def _env_value(path, key):
    """Value of KEY in a policies/*.env file (None if missing)"""
    if not os.path.exists(path):
        return None
    for line in open(path):
        line = line.strip()
        if line.startswith(key + "="):
            v = line.split("=", 1)[1].strip()
            return v[1:-1] if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'" else v
    return None


def describe_run(run_dir):
    """Print the phases of one run with their verdicts (for `once` runs)."""
    meta = {}
    mp = os.path.join(run_dir, "result.json")
    if os.path.exists(mp):
        meta = json.load(open(mp))
    sel = meta.get("selectivity", 1.0)
    settle = meta.get("settle_secs", 10)
    sink = read_sink(run_dir)
    hist = read_hist(run_dir)
    print("phase  target    achieved  sink_rate  expected  p50(med)  growth  verdict")
    for ph in read_phases(run_dir):
        if ph["end"] is None:
            continue
        j = judge_phase(sink, ph, sel, settle, meta.get("judge"))
        st = latency_stats(hist, ph["start"] + settle * 1000, ph["end"])
        print("%5d %8.0f %10s %10s %9s %9s %7s  %s %s | p50 %s p99 %s ms" % (
            ph["i"], ph["rate"], "%.0f" % (ph["achieved"] or 0), j.get("out_rate", "-"),
            j.get("expected_rate", "-"), j.get("p50_median_ms", "-"), j.get("p50_growth_ms", "-"),
            j["verdict"], j.get("reason", ""), st.get("p50_ms", "-"), st.get("p99_ms", "-")))
    chk = read_check(run_dir)
    if chk:
        print("correctness check: %d violations over %d records" % chk)


def main(argv):
    if len(argv) == 3 and argv[1] == "report":
        print(report(argv[2]))
    elif len(argv) == 3 and argv[1] == "run":
        describe_run(argv[2])
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
