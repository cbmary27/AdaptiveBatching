#!/usr/bin/env python3
"""Team 8: spike test. A steady load, a short burst, then the steady load
again, run once per policy (and rep), to see how each policy reacts and how
fast latency comes back after the burst.

It sits beside the experiment harness and changes none of it: every run is a
plain `bench.py once` call (same build, nodes, placement, priming, logs), and
the analysis reuses analyze.py's readers. Only new files live here.

    # 3 reps of static, batchrate and busy on CloudLab (taxi pipeline)
    python3 scripts/spike/spike.py run --name taxi-spike --rate 60000 --peak 130000 \\
        --policies static,batchrate,busy --set MaxBatchSize=131072 \\
        --nodes "node1 node2 node3 node4"

    # rewrite the summary / CSV / plot (run does this at the end too)
    python3 scripts/spike/spike.py report results/spike/taxi-spike

    # quick local check (everything on this machine, short phases, 1 rep)
    python3 scripts/spike/spike.py run --name local-spike --rate 5000 --peak 20000 \\
        --before 20 --spike 10 --after 30 --reps 1 --policies static,batchrate

Load shape (producer phases):  rate for --before s, peak for --spike s,
rate for --after s. The spike starts at t = 0 in the plots and tables.

Results: results/spike/<name>/
    spike.json        the settings of this test
    runs/<policy>-rep<k>/...   one bench.py "once" experiment per run
    summary.md        per policy (mean +- std over reps): latency before the
                      spike, peak p99 during it, recovery time, delivery
    timeline.csv      per policy and second: p50, p99, sink records/s
    spike.png         latency + throughput over time (+ batch sizes of rep 1)

Only the Python standard library is needed; matplotlib is optional (plot).
"""

import argparse
import glob
import json
import os
import re
import statistics
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
EXP_DIR = os.path.join(REPO, "scripts", "experiments")
sys.path.insert(0, EXP_DIR)
import analyze  # noqa: E402  (read-only reuse of the harness readers)
import bench  # noqa: E402

# Recovery = the first second after the spike from which the per-second p99
# stays at or below max(RECOVER_FACTOR x p99 before the spike,
# p99 before + RECOVER_SLACK_MS) for RECOVER_HOLD_S seconds in a row.
RECOVER_FACTOR = 1.5
RECOVER_SLACK_MS = 20.0
RECOVER_HOLD_S = 5
# Seconds before the spike used for the "before" numbers (the first part of
# --before is warm-up: the job and the policies settle there).
PRE_WINDOW_S = 30


def slug(s):
    return re.sub(r"[^A-Za-z0-9._-]", "_", s)


def run_folder(test_dir, policy, rep):
    return os.path.join(test_dir, "runs", "%s-rep%d" % (slug(policy), rep))


def inner_run_dir(folder):
    """The run_once.sh folder inside one bench.py once experiment."""
    hits = sorted(glob.glob(os.path.join(folder, "runs", "once", "*", "rep1")))
    return hits[0] if hits else None


def run_status(folder):
    d = inner_run_dir(folder)
    if not d or not os.path.exists(os.path.join(d, "result.json")):
        return None
    return json.load(open(os.path.join(d, "result.json"))).get("status")


# --------------------------------------------------------------------------
# run
# --------------------------------------------------------------------------

def cmd_run(a):
    test_dir = os.path.abspath(os.path.join(a.results, a.name))
    spec_path = os.path.join(test_dir, "spike.json")
    policies = [p for p in a.policies.split(",") if p]
    phases = "%d:%ds,%d:%ds,%d:%ds" % (a.rate, a.before, a.peak, a.spike, a.rate, a.after)
    spec = dict(name=a.name, pipeline=a.pipeline, policies=policies, reps=a.reps, rate=a.rate,
                peak=a.peak, before=a.before, spike=a.spike, after=a.after, phases=phases,
                nodes=a.nodes, set=a.set or [], env=a.env or [], par=a.par or [])
    if os.path.exists(spec_path):
        old = json.load(open(spec_path))
        same = {k: old.get(k) for k in ("pipeline", "phases", "set", "env", "par", "nodes")}
        now = {k: spec[k] for k in same}
        if same != now:
            sys.exit("%s was started with other settings:\n  then: %s\n  now:  %s\n"
                     "Use another --name, or the same settings to resume." % (test_dir, same, now))
        print("resuming %s (finished runs are skipped)" % test_dir)
    os.makedirs(os.path.join(test_dir, "runs"), exist_ok=True)
    json.dump(spec, open(spec_path, "w"), indent=1)

    # Interleave policies inside each rep, so slow drift of the machines
    # (or of Kafka) hits every policy alike.
    for rep in range(1, a.reps + 1):
        for pol in policies:
            folder = run_folder(test_dir, pol, rep)
            st = run_status(folder)
            if st == "ok":
                print("skip (done): %s rep %d" % (pol, rep))
                continue
            cmd = [sys.executable, os.path.join(EXP_DIR, "bench.py"), "once", "--policy", pol,
                   "--phases", phases]
            if os.path.exists(os.path.join(folder, "experiment.json")):
                cmd += ["--exp", folder, "--retry-failed"]  # rerun a failed run in place
            else:
                cmd += ["--pipeline", a.pipeline, "--results", os.path.join(test_dir, "runs"),
                        "--name", os.path.basename(folder)]
                if a.nodes:
                    cmd += ["--nodes", a.nodes]
                if a.coord_ip:
                    cmd += ["--coord-ip", a.coord_ip]
                for flag, vals in (("--set", a.set), ("--env", a.env), ("--par", a.par)):
                    for v in vals or []:
                        cmd += [flag, v]
            print("\n=== %s | rep %d/%d | phases %s" % (pol, rep, a.reps, phases), flush=True)
            subprocess.call(cmd)
            print("-> %s" % (run_status(folder) or "no result"), flush=True)
    print(report(test_dir))


# --------------------------------------------------------------------------
# report
# --------------------------------------------------------------------------

def per_second(hist, t0):
    """{second relative to t0: merged histogram}. Second s holds records that
    reached the sink in (t0 + (s-1) s, t0 + s s]."""
    out = {}
    for ts, h in hist:
        s = -((t0 - ts) // 1000)  # ceil((ts - t0) / 1000)
        m = out.setdefault(s, {})
        for b, c in h.items():
            m[b] = m.get(b, 0) + c
    return out


def hist_pcts(h):
    n = sum(h.values())
    if not n:
        return None
    st = analyze.latency_stats([(1, h)], 0, 1)
    return dict(n=n, p50=st.get("p50_ms"), p99=st.get("p99_ms"))


def analyze_run(run_dir):
    phases = analyze.read_phases(run_dir)
    if len(phases) < 3 or any(p["end"] is None for p in phases[:3]):
        return None
    t0, t1 = phases[1]["start"], phases[1]["end"]
    spike_s = (t1 - t0) / 1000.0
    after_end = phases[2]["end"]
    hist = analyze.read_hist(run_dir)
    if not hist:
        return None
    secs = per_second(hist, t0)
    timeline = {s: hist_pcts(h) for s, h in secs.items()}

    pre = analyze.latency_stats(hist, t0 - PRE_WINDOW_S * 1000, t0)
    during = analyze.latency_stats(hist, t0, after_end)
    pre_p99 = pre.get("p99_ms") or 0.0
    limit = max(RECOVER_FACTOR * pre_p99, pre_p99 + RECOVER_SLACK_MS)
    peak_p99 = max((v["p99"] for s, v in timeline.items() if v and 0 < s <= (after_end - t0) / 1000.0),
                   default=None)

    # recovery: from the end of the spike, first second that starts a run of
    # RECOVER_HOLD_S seconds all under the limit (a second with no records
    # does not count as recovered)
    end_s = int(round(spike_s))
    last_s = int((after_end - t0) / 1000.0)
    recovery = None
    for s in range(end_s + 1, last_s - RECOVER_HOLD_S + 2):
        win = [timeline.get(s + k) for k in range(RECOVER_HOLD_S)]
        if all(w and w["p99"] is not None and w["p99"] <= limit for w in win):
            recovery = s - end_s - 1  # seconds after the spike ended
            break

    # delivery: records produced in the 3 phases vs records at the sink
    # after the first phase began (priming records are older)
    meta = json.load(open(os.path.join(run_dir, "result.json"))) if os.path.exists(
        os.path.join(run_dir, "result.json")) else {}
    sel = meta.get("selectivity", 1.0)
    sent = sum(p["sent"] or 0 for p in phases[:3])
    got = sum(sum(h.values()) for ts, h in hist if ts > phases[0]["start"])
    chk = analyze.read_check(run_dir)
    return dict(pre_p50=pre.get("p50_ms"), pre_p99=pre_p99, during_p99=during.get("p99_ms"),
                peak_p99=peak_p99, recovery_s=recovery, limit_ms=round(limit, 1),
                peak_target=phases[1]["rate"], peak_achieved=phases[1]["achieved"],
                delivered=got / (sent * sel) if sent else None,
                violations=chk[0] if chk else None, timeline=timeline, t0=t0,
                spike_s=spike_s, after_s=(after_end - t1) / 1000.0, before_s=(t0 - phases[0]["start"]) / 1000.0)


def mean_std(vals, digits=0):
    vals = [v for v in vals if v is not None]
    if not vals:
        return "-"
    m = statistics.mean(vals)
    if len(vals) == 1:
        return "%.*f" % (digits, m)
    return "%.*f ± %.*f" % (digits, m, digits, statistics.stdev(vals))


def report(test_dir):
    spec = json.load(open(os.path.join(test_dir, "spike.json")))
    rows, merged, sizes = [], {}, {}
    for pol in spec["policies"]:
        res = []
        for rep in range(1, spec["reps"] + 1):
            folder = run_folder(test_dir, pol, rep)
            d = inner_run_dir(folder)
            if not d or run_status(folder) != "ok":
                continue
            r = analyze_run(d)
            if r:
                res.append(r)
                # merge reps second by second (histograms add up)
                hist = analyze.read_hist(d)
                for s, h in per_second(hist, r["t0"]).items():
                    m = merged.setdefault(pol, {}).setdefault(s, {})
                    for b, c in h.items():
                        m[b] = m.get(b, 0) + c
                if pol not in sizes:
                    regex = bench.load_policy(pol).get("SIZE_LOG")
                    ch = analyze.read_size_changes(d, regex)
                    if ch:
                        # Go log times are local wall clock, 1 s resolution
                        sizes[pol] = [(ts - r["t0"] / 1000.0, op, size) for ts, op, size in ch]
        unrec = sum(1 for r in res if r["recovery_s"] is None)
        rows.append([pol, "%d/%d" % (len(res), spec["reps"]),
                     mean_std([r["pre_p50"] for r in res]), mean_std([r["pre_p99"] for r in res]),
                     mean_std([r["peak_p99"] for r in res]), mean_std([r["during_p99"] for r in res]),
                     mean_std([r["recovery_s"] for r in res]) + (" (%d never)" % unrec if unrec else ""),
                     mean_std([r["peak_achieved"] for r in res]),
                     mean_std([100 * r["delivered"] if r["delivered"] else None for r in res], 1),
                     str(sum(r["violations"] or 0 for r in res)) if any(
                         r["violations"] is not None for r in res) else "-"])

    lines = ["# Spike test: %s" % spec["name"], "",
             "Pipeline **%s**. Load: %d rec/s for %d s, **%d rec/s for %d s** (the spike, t = 0), "
             "then %d rec/s for %d s. %d rep(s) per policy." % (
                 spec["pipeline"], spec["rate"], spec["before"], spec["peak"], spec["spike"],
                 spec["rate"], spec["after"], spec["reps"]),
             "Settings: %s" % (" ".join(spec["set"] + spec["env"] + ["--par " + p for p in spec["par"]]) or "defaults"),
             "",
             "| policy | runs ok | p50 before (ms) | p99 before (ms) | peak 1 s p99 (ms) | p99 spike+after (ms) "
             "| recovery (s) | peak achieved (rec/s) | delivered (%) | violations |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    lines += ["| " + " | ".join(r) + " |" for r in rows]
    lines += ["",
              "- *before*: the last %d s before the spike. *peak 1 s p99*: highest per-second p99 from the "
              "spike start to the end. *p99 spike+after*: p99 of every record from the spike start to the end." % PRE_WINDOW_S,
              "- *recovery*: seconds after the spike ends until the per-second p99 stays at or below "
              "max(%.1f x p99 before, p99 before + %.0f ms) for %d s in a row; *never* = not within the run." % (
                  RECOVER_FACTOR, RECOVER_SLACK_MS, RECOVER_HOLD_S),
              "- *peak achieved*: the producer's real rate during the spike. If it is well below the target, "
              "the producer or Kafka was the limit, not the pipeline.",
              "- *delivered*: sink records / (records sent x pipeline selectivity); about 100% means nothing "
              "was lost. *violations*: the taxi sink's own per-route count check.", ""]
    text = "\n".join(lines)
    open(os.path.join(test_dir, "summary.md"), "w").write(text)

    with open(os.path.join(test_dir, "timeline.csv"), "w") as f:
        f.write("policy,second,records,p50_ms,p99_ms\n")
        for pol, secs in merged.items():
            for s in sorted(secs):
                p = hist_pcts(secs[s])
                if p:
                    f.write("%s,%d,%d,%s,%s\n" % (pol, s, p["n"], p["p50"], p["p99"]))
    plot(test_dir, spec, merged, sizes)
    return text


def plot(test_dir, spec, merged, sizes):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("(matplotlib not installed: no spike.png)")
        return
    if not merged:
        return
    n = 3 if sizes else 2
    fig, ax = plt.subplots(n, 1, figsize=(10, 3.2 * n), sharex=True)
    lo, hi = -spec["before"], spec["spike"] + spec["after"]
    reps = max(1, spec["reps"])
    for pol, secs in merged.items():
        xs = [s for s in sorted(secs) if lo <= s <= hi]
        pc = [hist_pcts(secs[s]) for s in xs]
        pts = [(x, p) for x, p in zip(xs, pc) if p]
        line, = ax[0].plot([x for x, _ in pts], [p["p99"] for _, p in pts], label="%s p99" % pol, lw=1.6)
        ax[0].plot([x for x, _ in pts], [p["p50"] for _, p in pts], color=line.get_color(), lw=1, ls="--",
                   label="%s p50" % pol)
        ax[1].plot([x for x, _ in pts], [p["n"] / reps for _, p in pts], color=line.get_color(), lw=1.4, label=pol)
    for a_ in ax:
        a_.axvspan(0, spec["spike"], color="#f4a261", alpha=0.18, lw=0)
        a_.grid(alpha=0.3)
    ax[0].set_yscale("log")
    ax[0].set_ylabel("latency per second (ms, log)")
    ax[0].legend(fontsize=8, ncol=2)
    ax[0].set_title("Spike %d -> %d rec/s for %d s (shaded), %s pipeline, %d rep(s) merged" % (
        spec["rate"], spec["peak"], spec["spike"], spec["pipeline"], spec["reps"]))
    ax[1].set_ylabel("sink records/s (mean of reps)")
    ax[1].legend(fontsize=8)
    if sizes:
        for pol, ch in sizes.items():
            ops = sorted({op for _, op, _ in ch})
            for op in ops:
                pts = [(t, s) for t, o, s in ch if o == op and lo <= t <= hi]
                if pts:
                    ax[2].step([t for t, _ in pts], [s / 1024 for _, s in pts], where="post", lw=1, alpha=0.8,
                               label="%s %s" % (pol, op) if len(ops) <= 6 else None)
        ax[2].set_ylabel("batch size (KB), rep 1")
        ax[2].set_yscale("log")
        if ax[2].get_legend_handles_labels()[0]:
            ax[2].legend(fontsize=7, ncol=2)
    ax[-1].set_xlabel("seconds from spike start")
    ax[-1].set_xlim(lo, hi)
    fig.tight_layout()
    fig.savefig(os.path.join(test_dir, "spike.png"), dpi=130)
    plt.close(fig)


# --------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run", help="run the spike for every policy and rep, then report")
    p.add_argument("--name", required=True, help="test folder name under --results (same name = resume)")
    p.add_argument("--pipeline", default="taxi", help="pipeline (default taxi)")
    p.add_argument("--policies", default="static,batchrate", help="comma list, e.g. static,batchrate,busy "
                   "or static:8192 (default static,batchrate)")
    p.add_argument("--rate", type=int, required=True, help="steady rate before and after the spike (rec/s)")
    p.add_argument("--peak", type=int, required=True, help="rate during the spike (rec/s)")
    p.add_argument("--before", type=int, default=60, help="seconds at --rate before the spike (default 60; "
                   "the last %d are the 'before' numbers)" % PRE_WINDOW_S)
    p.add_argument("--spike", type=int, default=15, help="spike length in seconds (default 15)")
    p.add_argument("--after", type=int, default=90, help="seconds at --rate after the spike (default 90)")
    p.add_argument("--reps", type=int, default=3, help="repetitions per policy (default 3)")
    p.add_argument("--nodes", default="", help='other CloudLab nodes, e.g. "node1 node2 node3 node4"')
    p.add_argument("--coord-ip", help="passed to bench.py")
    p.add_argument("--set", action="append", metavar="KEY=VALUE", help="config.yaml override, every policy")
    p.add_argument("--env", action="append", metavar="HOLO_X=V", help="extra HOLO_* variable, every policy")
    p.add_argument("--par", action="append", metavar="OP=N", help="operator parallelism, e.g. routeStats=1")
    p.add_argument("--results", default=os.path.join(REPO, "results", "spike"),
                   help="parent folder (default results/spike)")
    p.set_defaults(fn=cmd_run)
    p = sub.add_parser("report", help="rewrite summary.md, timeline.csv and spike.png")
    p.add_argument("dir")
    p.set_defaults(fn=lambda a: print(report(os.path.abspath(a.dir))))
    args = ap.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
