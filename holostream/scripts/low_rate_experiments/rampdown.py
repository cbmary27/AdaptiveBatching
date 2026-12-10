#!/usr/bin/env python3
"""Team 8: ramp-down experiment. How do the batch size policies behave when
the load goes DOWN from the healthy rate, step by step, in one run?

  Step 1 (capacity): the harness's capacity stage, unchanged (scripts/experiments/
      bench.py): coarse ramp + fine ramp, --reps times per policy.
  Step 2 (ramp-down): healthy rate = --healthy x the baseline's mean capacity
      (as in the harness's latency stage). Then, --reps times per policy (interleaved,
      static first), ONE run whose rate starts at the healthy rate and steps
      down to --to-rate (warm-up phase first, then --steps steps of
      --rd-step-secs each, no restart in between). Each step is measured on
      its own: latency (p50/p95/p99/mean of every record) and throughput
      (sink rate vs expected, kept up or not).

Reuses scripts/experiments/bench.py and analyze.py (imported, not copied or
changed): experiment folder, build, runs (run_once.sh), policies, pipelines,
capacity stage, judging and percentiles.

Usage (from the repo root; Kafka must run on localhost:9092):

  scripts/low_rate_experiments/rampdown.py run --pipeline taxi --policy busy \\
        --nodes "node1 node2 node3 node4" --name taxi-rampdown --capacity-max 180000
  scripts/low_rate_experiments/rampdown.py run --exp results/low_rate_experiments/<name>   # resume
  scripts/low_rate_experiments/rampdown.py report results/low_rate_experiments/<name>

See scripts/low_rate_experiments/README.md for the details.
"""

import argparse
import csv
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
EXPERIMENTS = os.path.join(os.path.dirname(HERE), "experiments")  # scripts/experiments (the experiment harness)
sys.path.insert(0, EXPERIMENTS)
import analyze  # noqa: E402
import bench  # noqa: E402

STAGE = "rampdown"


# --------------------------------------------------------------------------
# Rates of the ramp-down
# --------------------------------------------------------------------------

def healthy_rate(exp):
    """Same rule as the harness's latency stage: --rate if given, else --healthy x the
    baseline's mean fine capacity."""
    if exp.get("latency_rate_given"):
        rate = exp["latency_rate_given"]
    else:
        caps = [r["capacity"] for r in analyze.load_results(exp["dir"])
                if r["stage"] == "capacity-fine" and r["policy"] == exp["baseline"] and r["status"] == "ok"]
        if len(caps) < exp["reps"]:
            sys.exit("need %d finished capacity reps of the baseline %s first (have %d)" % (
                exp["reps"], exp["baseline"], len(caps)))
        rate = exp["healthy_fraction"] * sum(caps) / len(caps)
    return int(round(rate, -2 if rate >= 1000 else -1))


def step_rates(rd, start):
    """--rates if given, else --steps rates evenly spaced from start down to --to-rate"""
    if rd.get("rates"):
        return [int(r) for r in rd["rates"]]
    n, end = rd["steps"], rd["to_rate"]
    if n < 2:
        return [start]
    return [int(round(start + (end - start) * k / (n - 1), -2)) for k in range(n)]


# --------------------------------------------------------------------------
# Measuring the steps of one run
# --------------------------------------------------------------------------

def measure_steps(exp, pipe, run_dir, res, rates):
    """Per step (after its first --rd-settle-secs): latency of every record
    and throughput. The warm-up phase is not measured."""
    rd = exp["rampdown"]
    phases = analyze.read_phases(run_dir)
    steps_ph = phases[1:] if rd["warmup_secs"] > 0 else phases
    if len(steps_ph) < len(rates) or any(p["end"] is None for p in steps_ph[:len(rates)]):
        res["status"] = "failed: producer did not finish all %d steps (see producer.log)" % len(rates)
        return
    sink = analyze.read_sink(run_dir)
    hist = analyze.read_hist(run_dir)
    steps = []
    for ph in steps_ph[:len(rates)]:
        j = analyze.judge_phase(sink, ph, pipe["selectivity"], rd["settle_secs"], exp["judge"])
        t0 = ph["start"] + rd["settle_secs"] * 1000
        lat = analyze.latency_stats(hist, t0, ph["end"])
        if not lat.get("count"):  # sink without histograms
            lat = analyze.latency_stats_approx(sink, t0, ph["end"])
        steps.append(dict(rate=ph["rate"], achieved=ph["achieved"], verdict=j["verdict"],
                          reason=j.get("reason", ""), out_rate=j.get("out_rate"),
                          expected_rate=j.get("expected_rate"), keep_up_ratio=j.get("keep_up_ratio"),
                          latency=lat))
    res["steps"] = steps
    chk = analyze.read_check(run_dir)
    res["check_violations"] = chk[0] if chk else None


def stage_rampdown(exp, pipe, policies):
    rd = exp["rampdown"]
    start = healthy_rate(exp)
    rates = step_rates(rd, start)
    rd["start_rate"], rd["rates_used"] = start, rates
    bench.save_exp(exp)
    warm = (start, rd["warmup_secs"]) if rd["warmup_secs"] > 0 else None
    phases = bench.phases_str(rates, rd["step_secs"], warm)
    bench.log("ramp-down from %d to %d rec/s in %d steps of %d s (warm-up %d s)" % (
        rates[0], rates[-1], len(rates), rd["step_secs"], rd["warmup_secs"]))
    for rep in range(1, exp["reps"] + 1):
        for pol in policies:
            run_dir = os.path.join(exp["dir"], "runs", STAGE, bench.slug(pol["spec"]), "rep%d" % rep)
            res = bench.do_run(exp, pipe, pol, run_dir, phases, STAGE, rep)  # no early stop: all steps run
            if res["status"] == "ok" and "steps" not in res:
                measure_steps(exp, pipe, run_dir, res, rates)
            bench.save(res, run_dir)
            if res["status"] == "ok":
                first, last = res["steps"][0], res["steps"][-1]
                bench.log("  %s rep %d: p50 %s ms at %.0f -> %s ms at %.0f rec/s, kept up %d/%d steps" % (
                    pol["spec"], rep, first["latency"].get("p50_ms"), first["rate"],
                    last["latency"].get("p50_ms"), last["rate"],
                    sum(1 for s in res["steps"] if s["verdict"] == "pass"), len(res["steps"])))


# --------------------------------------------------------------------------
# Report
# --------------------------------------------------------------------------

def _cell(vals, base_m=None, digits=1):
    m, s, n = analyze._mean_std(vals)
    if m is None:
        return "n/a"
    txt = analyze._fmt(m, s, digits)
    if base_m is not None:
        txt += " (%s)" % analyze._delta(m, base_m)
    return txt


def report(exp_dir):
    """summary.md = the harness's report up to its latency step (header + capacity),
    then the ramp-down tables. Also rampdown_steps.csv and plots."""
    exp = json.load(open(os.path.join(exp_dir, "experiment.json")))
    text = analyze.report(exp_dir)  # header + capacity (+ capacity.png, capacity_runs.csv)
    head = text.split("## Step 2")[0].rstrip() + "\n"

    baseline = exp["baseline"]
    policies = [baseline] + [p for p in exp["policies"] if p != baseline]
    results = analyze.load_results(exp_dir)
    rdr = [r for r in results if r["stage"] == STAGE]
    rd = exp.get("rampdown", {})
    rates = rd.get("rates_used") or []

    # one row per run and step
    with open(os.path.join(exp_dir, "rampdown_steps.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        cols = ["p50_ms", "p95_ms", "p99_ms", "mean_ms", "max_ms", "count"]
        w.writerow(["policy", "rep", "status", "step", "rate_rps", "achieved_rps", "verdict", "out_rate",
                    "expected_rate", "keep_up_ratio"] + cols + ["reason", "run_dir"])
        for r in rdr:
            for k, s in enumerate(r.get("steps", []), 1):
                lat = s.get("latency", {})
                w.writerow([r["policy"], r["rep"], r["status"], k, s["rate"], s["achieved"], s["verdict"],
                            s.get("out_rate"), s.get("expected_rate"), s.get("keep_up_ratio")]
                           + [lat.get(c) for c in cols] + [s.get("reason", ""), r["run_dir"]])

    # values[policy][step index] -> list over reps of step dicts
    ok = {p: [r for r in rdr if r["policy"] == p and r["status"] == "ok" and r.get("steps")] for p in policies}

    def per_step(p, k, fn):
        return [fn(r["steps"][k]) for r in ok[p] if k < len(r["steps"])]

    L = [head]
    L.append("## Step 2: ramp-down from the healthy rate\n")
    if rates:
        L.append("One run per policy and rep: warm-up %d s at %.0f rec/s, then %d steps of %d s from %.0f down "
                 "to %.0f rec/s (no restart between steps). Each step is measured after its first %d s: "
                 "percentiles over every record (2%% histogram buckets), mean ± sample std over the reps, "
                 "%% vs `%s` in brackets.\n" % (
                     rd["warmup_secs"], rd["start_rate"], len(rates), rd["step_secs"], rates[0], rates[-1],
                     rd["settle_secs"], baseline))
    for title, key in (("p50 latency (ms)", "p50_ms"), ("p99 latency (ms)", "p99_ms"),
                       ("mean latency (ms)", "mean_ms")):
        L.append("### %s\n" % title)
        L.append("| rate (rec/s) | " + " | ".join("`%s`" % p for p in policies) + " |")
        L.append("|---" * (len(policies) + 1) + "|")
        for k, rate in enumerate(rates):
            base_vals = per_step(baseline, k, lambda s: s["latency"].get(key))
            base_m = analyze._mean_std(base_vals)[0]
            row = [_cell(base_vals)]
            for p in policies[1:]:
                row.append(_cell(per_step(p, k, lambda s: s["latency"].get(key)), base_m))
            L.append("| %.0f | %s |" % (rate, " | ".join(row)))
        L.append("")

    L.append("### Throughput\n")
    L.append("Sink rate in rec/s (expected = rate x selectivity %.3f), and in how many reps the step kept up "
             "(sink ≥ %.0f%% of expected, p50 not growing, median p50 ≤ %.0f ms).\n" % (
                 rdr[0]["selectivity"] if rdr else 1.0, 100 * (1 - exp["judge"]["tolerance"]),
                 exp["judge"]["latency_cap_ms"]))
    L.append("| rate (rec/s) | expected | " + " | ".join("`%s`" % p for p in policies) + " |")
    L.append("|---" * (len(policies) + 2) + "|")
    for k, rate in enumerate(rates):
        exp_rate = None
        row = []
        for p in policies:
            outs = per_step(p, k, lambda s: s.get("out_rate"))
            exps = per_step(p, k, lambda s: s.get("expected_rate"))
            exp_rate = exp_rate or (exps[0] if exps else None)
            kept = per_step(p, k, lambda s: s["verdict"] == "pass")
            m = analyze._mean_std(outs)[0]
            row.append("%s (kept up %d/%d)" % ("n/a" if m is None else "%.0f" % m, sum(kept), len(kept)))
        L.append("| %.0f | %s | %s |" % (rate, "n/a" if exp_rate is None else "%.0f" % exp_rate, " | ".join(row)))
    L.append("")

    viol = [r.get("check_violations") for r in rdr if r.get("check_violations") is not None]
    if viol:
        L.append("- **Correctness (ramp-down runs):** %s" % (
            "0 violations" if sum(viol) == 0 else "%d violations" % sum(viol)))
    for p in policies:
        bad = [(r["rep"], k + 1, s["rate"]) for r in ok[p] for k, s in enumerate(r["steps"]) if s["verdict"] != "pass"]
        if bad:
            L.append("- `%s` did not keep up in %d step(s): %s" % (
                p, len(bad), ", ".join("rep %d step %d (%.0f)" % b for b in bad)))

    failed = [r for r in results if r["status"] != "ok"]
    if failed:
        L.append("\n## Failed runs (not counted)\n")
        for r in failed:
            L.append("- `%s`: %s" % (r["run_dir"], r["status"]))
    L.append("\nRaw numbers: `capacity_runs.csv`, `rampdown_steps.csv`. Each run folder has its logs, "
             "`config.yaml`, `env.txt` and `result.json`.")

    plots = []
    if os.path.exists(os.path.join(exp_dir, "capacity.png")):
        plots.append("capacity.png")
    plots += make_plots(exp_dir, policies, rates, per_step)
    if plots:
        L.append("\n## Figures\n")
        for p in plots:
            L.append("![%s](%s)" % (p, p))
    out = "\n".join(L) + "\n"
    with open(os.path.join(exp_dir, "summary.md"), "w", encoding="utf-8") as f:
        f.write(out)
    return out


def make_plots(exp_dir, policies, rates, per_step):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return []
    if not rates:
        return []
    colors = ["#4c72b0", "#dd8452", "#55a868", "#c44e52", "#8172b3"]
    made = []

    # latency vs rate: two panels (p50, p99), one line per policy, mean ± std over the reps
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.8))
    for ax, key, title in ((axes[0], "p50_ms", "p50"), (axes[1], "p99_ms", "p99")):
        for i, p in enumerate(policies):
            xs, ms, ss = [], [], []
            for k, rate in enumerate(rates):
                m, s, n = analyze._mean_std(per_step(p, k, lambda st: st["latency"].get(key)))
                if m is not None:
                    xs.append(rate / 1000.0)
                    ms.append(m)
                    ss.append(s)
            if xs:
                ax.errorbar(xs, ms, yerr=ss, marker="o", ms=4, lw=1.5, capsize=3,
                            color=colors[i % len(colors)], label=p)
        ax.invert_xaxis()  # the run goes from high to low rate
        ax.set_yscale("log")  # tens of ms and seconds both readable
        ax.set_xlabel("input rate (k rec/s), run goes left to right")
        ax.set_ylabel("%s latency (ms, log scale)" % title)
        ax.set_title("%s latency per step" % title)
        ax.grid(alpha=0.3)
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(exp_dir, "rampdown_latency.png"), dpi=130)
    plt.close(fig)
    made.append("rampdown_latency.png")

    # throughput: sink rate per step vs expected
    fig, ax = plt.subplots(figsize=(6.5, 3.8))
    exp_line = []
    for i, p in enumerate(policies):
        xs, ms = [], []
        for k, rate in enumerate(rates):
            m = analyze._mean_std(per_step(p, k, lambda st: st.get("out_rate")))[0]
            e = per_step(p, k, lambda st: st.get("expected_rate"))
            if m is not None:
                xs.append(rate / 1000.0)
                ms.append(m / 1000.0)
                if i == 0 and e:
                    exp_line.append((rate / 1000.0, e[0] / 1000.0))
        if xs:
            ax.plot(xs, ms, marker="o", ms=4, lw=1.5, color=colors[i % len(colors)], label=p)
    if exp_line:
        ax.plot([x for x, _ in exp_line], [y for _, y in exp_line], ls="--", color="grey", lw=1, label="expected")
    ax.invert_xaxis()
    ax.set_xlabel("input rate (k rec/s), run goes left to right")
    ax.set_ylabel("sink rate (k rec/s)")
    ax.set_title("throughput per step")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(exp_dir, "rampdown_throughput.png"), dpi=130)
    plt.close(fig)
    made.append("rampdown_throughput.png")
    return made


# --------------------------------------------------------------------------
# Command line
# --------------------------------------------------------------------------

def cmd_run(args):
    if not args.exp:
        args.results = args.results or os.path.join(bench.REPO, "results", "low_rate_experiments")
    exp = bench.new_or_resume(args, STAGE)
    if "rampdown" not in exp:  # new experiment: keep the ramp-down settings with it
        exp["rampdown"] = dict(
            to_rate=args.to_rate, steps=args.steps, step_secs=args.rd_step_secs,
            warmup_secs=args.rd_warmup_secs, settle_secs=args.rd_settle_secs,
            rates=[int(float(r)) for r in args.rates.split(",")] if args.rates else None)
        bench.save_exp(exp)
    pipe = bench.load_pipeline(exp["pipeline"], {k: int(v) for k, v in exp["par_overrides"].items()})
    policies = [bench.load_policy(p) for p in exp["policies"]]
    if not exp.get("latency_rate_given"):
        bench.stage_capacity(exp, pipe, policies)  # the harness's capacity stage, unchanged
    stage_rampdown(exp, pipe, policies)
    print(report(exp["dir"]))
    bench.log("summary: %s" % os.path.join(exp["dir"], "summary.md"))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("run", help="capacity (harness) + ramp-down + report")
    g = p.add_argument_group("what to test (same meaning as in scripts/experiments/bench.py)")
    g.add_argument("--pipeline", help="pipeline name (scripts/experiments/pipelines/)")
    g.add_argument("--policy", help="policy to compare with the baseline; several: a,b")
    g.add_argument("--baseline", default="static", help="static or static:<bytes> (default static)")
    g.add_argument("--exp", help="resume this experiment folder")
    g.add_argument("--name", help="experiment folder name (default pipeline-policy-time)")
    g.add_argument("--results", help="parent folder (default results/low_rate_experiments)")
    g.add_argument("--nodes", default="", help='other CloudLab nodes, e.g. "node1 node2 node3 node4"')
    g.add_argument("--coord-ip", help="this node's IP on the experiment LAN (default: resolve node0)")
    g.add_argument("--set", action="append", metavar="KEY=VALUE", help="config.yaml override for every policy")
    g.add_argument("--env", action="append", metavar="HOLO_X=V", help="extra HOLO_* variable for every policy")
    g.add_argument("--par", action="append", metavar="OP=N", help="operator parallelism, e.g. --par routeStats=1")
    g = p.add_argument_group("capacity stage (harness, same defaults)")
    g.add_argument("--reps", type=int, default=3, help="repetitions per policy, capacity and ramp-down (default 3)")
    g.add_argument("--capacity-start", type=float, help="first rate of the coarse ramp (default: pipeline file)")
    g.add_argument("--capacity-max", type=float, help="last rate of the coarse ramp (default: pipeline file)")
    g.add_argument("--growth", type=float, default=1.3, help="coarse ramp factor (default 1.3)")
    g.add_argument("--fine-steps", type=int, default=6, help="fine ramp steps (default 6)")
    g.add_argument("--step-secs", type=int, default=30, help="seconds per capacity ramp step (default 30)")
    g.add_argument("--settle-secs", type=int, default=10, help="capacity steps: first seconds not judged (default 10)")
    g.add_argument("--fine-warmup-secs", type=int, default=20, help="capacity ramp warm-up (default 20)")
    g.add_argument("--healthy", type=float, default=0.7, help="start rate = this x baseline capacity (default 0.7)")
    g.add_argument("--rate", type=float, help="start the ramp-down at this rate instead (skips the capacity stage)")
    g.add_argument("--tolerance", type=float, default=0.05, help="kept up = sink rate >= (1 - this) x expected")
    g.add_argument("--latency-cap-ms", type=float, default=2000, help="kept up = median p50 <= this (default 2000)")
    g.add_argument("--retry-failed", action="store_true", help="when resuming, rerun failed runs")
    g.add_argument("--force-hardware", action="store_true", help="resume on different hardware anyway")
    g = p.add_argument_group("ramp-down")
    g.add_argument("--to-rate", type=float, default=10000, help="last (lowest) rate (default 10000)")
    g.add_argument("--steps", type=int, default=9, help="number of steps from the start rate to --to-rate (default 9)")
    g.add_argument("--rates", help="explicit step rates instead, e.g. 86600,60000,40000,20000,10000")
    g.add_argument("--rd-step-secs", type=int, default=30, help="seconds per ramp-down step (default 30)")
    g.add_argument("--rd-warmup-secs", type=int, default=60, help="warm-up at the start rate, not measured (default 60)")
    g.add_argument("--rd-settle-secs", type=int, default=10, help="first seconds of each step not measured (default 10)")
    p.set_defaults(fn=cmd_run)

    p = sub.add_parser("report", help="rewrite summary.md / CSVs / plots of an experiment")
    p.add_argument("exp")
    p.set_defaults(fn=lambda a: print(report(os.path.abspath(a.exp))))

    args = ap.parse_args()
    # bench.new_or_resume() reads these latency-stage settings; the ramp-down does not use them
    for k, v in (("warmup_secs", 30), ("measure_secs", 120)):
        if not hasattr(args, k):
            setattr(args, k, v)
    args.fn(args)


if __name__ == "__main__":
    main()
