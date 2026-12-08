#!/usr/bin/env python3
"""Team 8 benchmark harness: compare a batch size policy with static batching.

Pick a pipeline and a policy; the harness always runs the static baseline
next to it, on the same machines, with the same code and config:

  Step 1 (capacity): find each policy's maximum sustainable input rate.
      A coarse ramp (rates x1.3 per step) finds where the pipeline stops
      keeping up, then a fine ramp around that point measures it, --reps
      times per policy. Capacity = mean of the reps.
  Step 2 (latency): run every policy at one constant healthy rate
      (--healthy 0.7 x the BASELINE's capacity, so every policy gets the
      same input), --reps times, and compare p50/p95/p99 latency.

Usage (from the repo root; Kafka must run on localhost:9092):

  scripts/experiments/bench.py list
  scripts/experiments/bench.py run --pipeline taxi --policy batchtarget
  scripts/experiments/bench.py run --pipeline taxi --policy batchtarget \\
        --nodes "node1 node2 node3 node4" --set MaxBatchSize=131072
  scripts/experiments/bench.py run --exp results/experiments/<name>   # resume
  scripts/experiments/bench.py report results/experiments/<name>
  scripts/experiments/bench.py once --pipeline keyby --policy static:8192 \\
        --phases "2000:30s,4000:30s"

See scripts/experiments/README.md for the details.
"""

import argparse
import datetime
import json
import math
import os
import re
import shlex
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, HERE)
import analyze  # noqa: E402  (scripts/experiments/analyze.py)

SSH_OPTS = ["-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=10"]
BINARIES = {"worker": "./cmd/worker", "coordinator": "./cmd/coordinator", "client": "./cmd/client",
            "benchProducer": "./cmd/benchProducer"}


def log(msg):
    print("[bench %s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


# --------------------------------------------------------------------------
# Pipelines and policies (.env files: KEY=VALUE lines, # comments)
# --------------------------------------------------------------------------

def read_env_file(path):
    out = {}
    for line in open(path):
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        v = v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
            v = v[1:-1]
        out[k.strip()] = v
    return out


def list_defs(kind):
    d = os.path.join(HERE, kind)
    return sorted(f[:-4] for f in os.listdir(d) if f.endswith(".env"))


def load_pipeline(name, par_overrides):
    path = os.path.join(HERE, "pipelines", name + ".env")
    if not os.path.exists(path):
        sys.exit("unknown pipeline %r (have: %s)" % (name, ", ".join(list_defs("pipelines"))))
    p = read_env_file(path)
    p["name"] = name
    ops = []
    for spec in p["OPERATORS"].split():
        parts = spec.split(":")
        op = dict(name=parts[0], par=int(parts[1]), env=parts[2] if len(parts) > 2 else None)
        if op["name"] in par_overrides:
            if not op["env"]:
                sys.exit("operator %s of %s has a fixed parallelism" % (op["name"], name))
            op["par"] = par_overrides[op["name"]]
        ops.append(op)
    unknown = set(par_overrides) - {o["name"] for o in ops}
    if unknown:
        sys.exit("--par: no operator(s) %s in %s" % (", ".join(sorted(unknown)), name))
    p["ops"] = ops
    p["selectivity"] = float(p.get("SELECTIVITY", 1.0))
    if name == "join":
        import csv
        sys.path.insert(0, os.path.join(REPO, "scripts", "batching"))
        from taxi_expected import expected
        dataset = os.path.join(REPO, "query/taxi/tripData/taxi_trips.csv")
        with open(dataset) as f:
            n = sum(1 for _ in csv.DictReader(f))
        p["selectivity"] = expected(dataset, n)[0] / (2*n)
    return p


def load_policy(spec):
    """'static', 'static:8192', or the name of a policies/<name>.env file."""
    name, _, arg = spec.partition(":")
    path = os.path.join(HERE, "policies", name + ".env")
    if not os.path.exists(path):
        sys.exit("unknown policy %r (have: %s, and static:<bytes>)" % (spec, ", ".join(list_defs("policies"))))
    p = read_env_file(path)
    p["spec"] = spec
    p["holo_env"] = {k: v for k, v in p.items() if k.startswith("HOLO_")}
    p["config"] = {k[4:]: v for k, v in p.items() if k.startswith("CFG_")}
    if arg:
        if name != "static" or not arg.isdigit():
            sys.exit("only static takes a size: static:<bytes>, got %r" % spec)
        p["config"]["BatchSize"] = arg
    return p


# --------------------------------------------------------------------------
# Hosts, hardware, config
# --------------------------------------------------------------------------

def sh(cmd, host=None, check=True):
    if host:
        cmd = ["ssh"] + SSH_OPTS + ["-n", host, cmd]
        r = subprocess.run(cmd, capture_output=True, text=True)
    else:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError("%s failed: %s" % (cmd, r.stderr.strip()))
    return r.stdout.strip()


def resolve(host):
    out = sh("getent hosts %s | awk '{print $1; exit}'" % shlex.quote(host), check=False)
    if not out:
        sys.exit("cannot resolve %s" % host)
    return out


LINUX_HW_CMD = ("echo \"$(hostname)|$(nproc)|$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs)|"
          "$(awk '/MemTotal/ {printf \"%.0f\", $2/1048576}' /proc/meminfo)\"")

MAC_HW_CMD = (
    'echo "$(hostname)|$(sysctl -n hw.logicalcpu)|'
    '$(sysctl -n machdep.cpu.brand_string)|'
    '$(sysctl -n hw.memsize | awk \'{printf "%.0f", $1/1073741824}\')"'
)

HW_CMD = (
    'if [ "$(uname -s)" = "Darwin" ]; then '
    + MAC_HW_CMD
    + '; else '
    + LINUX_HW_CMD
    + '; fi'
)


def hardware(nodes):
    hosts = {}
    for h in ["local"] + list(nodes):
        try:
            name, cores, cpu, mem = sh(HW_CMD, None if h == "local" else h).split("|")
        except Exception as e:  # noqa: BLE001
            sys.exit("cannot reach %s: %s (ssh -A to node0? host keys?)" % (h, e))
        hosts[h] = dict(hostname=name, cores=int(cores), cpu=cpu, mem_gb=int(mem or 0))
    git = sh("cd %s && git rev-parse --short HEAD 2>/dev/null && git rev-parse --abbrev-ref HEAD 2>/dev/null "
             "&& git status --porcelain 2>/dev/null | grep -v '^??' | wc -l" % shlex.quote(REPO), check=False).split()
    gitdesc = "%s on %s%s" % (git[0], git[1], " (+%s uncommitted changes)" % git[2] if git[2:] and git[2] != "0" else "") \
        if len(git) >= 2 else "not a git checkout"
    return dict(hosts=hosts, git=gitdesc)


def same_hardware(a, b):
    """Same machines for the comparison? (hostnames may differ, CPUs may not)"""
    ka = sorted((d["cores"], d["cpu"], d["mem_gb"]) for d in a["hosts"].values())
    kb = sorted((d["cores"], d["cpu"], d["mem_gb"]) for d in b["hosts"].values())
    return ka == kb


def make_config(exp, policy, run_dir):
    """config.yaml of one run: the repo's config + experiment overrides +
    policy overrides (+ coordinator address and placement on several nodes)."""
    text = open(os.path.join(REPO, "config.yaml")).read()
    over = dict(exp["config_overrides"])
    over.update(policy["config"])
    if exp["nodes"]:
        over["TaskPlacementPolicy"] = '"custom"'
        over["CustomTaskPlacementFile"] = '"./placement.txt"'
    for k, v in over.items():
        text, n = re.subn(r"(?m)^%s:.*$" % re.escape(k), "%s: %s" % (k, v), text)
        if n == 0:
            sys.exit("config.yaml has no key %s" % k)
    if exp["nodes"]:
        ip = exp["coord_ip"]
        text = re.sub(r"(?m)^(CoordinatorAddr:\s*)[^:\s]+:", r"\g<1>%s:" % ip, text)
        text = re.sub(r"(?m)^(CoordinatorMetricCollectorAddr:\s*)[^:\s]+:", r"\g<1>%s:" % ip, text)
    with open(os.path.join(run_dir, "config.yaml"), "w") as f:
        f.write(text)


def placement(exp, pipe):
    """Tasks per host. Local: all workers here (random placement). Several
    nodes: source and sink on node0, the others round robin over the nodes,
    so every hop between operators crosses the network."""
    total = sum(o["par"] for o in pipe["ops"])
    if not exp["nodes"]:
        return "local:%d" % total, None
    tasks, nxt = [], 0
    ops = pipe["ops"]
    for k, o in enumerate(ops):
        for _ in range(o["par"]):
            if k == 0 or k == len(ops) - 1 or o["name"] == "locationSource":
                tasks.append((o["name"], "local"))
            else:
                tasks.append((o["name"], exp["nodes"][nxt % len(exp["nodes"])]))
                nxt += 1
    count = {}
    for _, h in tasks:
        count[h] = count.get(h, 0) + 1
    ip = dict(exp["node_ips"], local=exp["coord_ip"])
    lines = ["%s: %s" % (op, ip[h]) for op, h in tasks]
    return " ".join("%s:%d" % kv for kv in count.items()), "\n".join(lines) + "\n"


# --------------------------------------------------------------------------
# One run
# --------------------------------------------------------------------------

def run_env(exp, pipe, policy):
    env = {k: v for k, v in os.environ.items() if not k.startswith("HOLO_")}  # no leftovers from the shell
    env["HOLO_QUERY"] = pipe["HOLO_QUERY"]
    for o in pipe["ops"]:
        if o["env"]:
            env[o["env"]] = str(o["par"])
    env.update(exp["extra_env"])
    env.update(policy["holo_env"])
    return env


def do_run(exp, pipe, policy, run_dir, phases, stage, rep, monitor=None):
    """Run one benchmark (unless run_dir already holds a finished one) and
    return its result dict. monitor(run_dir) -> True stops the producer."""
    rp = os.path.join(run_dir, "result.json")
    if os.path.exists(rp):
        r = json.load(open(rp))
        if r["status"] == "ok" or not exp.get("retry_failed"):
            log("skip (done before): %s -> %s" % (os.path.relpath(run_dir, exp["dir"]), r["status"]))
            return r
    if os.path.exists(run_dir):
        shutil.rmtree(run_dir)
    os.makedirs(run_dir)
    make_config(exp, policy, run_dir)
    hosts, plan = placement(exp, pipe)
    if plan:
        open(os.path.join(run_dir, "placement.txt"), "w").write(plan)
    env = run_env(exp, pipe, policy)
    producer_args = []
    args = shlex.split(pipe.get("PRODUCER_ARGS", ""))
    for i, a in enumerate(args):  # repo-relative file paths -> absolute
        producer_args.append(os.path.join(REPO, a) if i and args[i - 1] == "-file" else a)
    topic = re.sub(r"[^A-Za-z0-9._-]", "-", "bench-%s-%s-%s" % (
        exp["name"], os.path.basename(os.path.dirname(run_dir)), os.path.basename(run_dir)))[:175] + "-" + __import__("uuid").uuid4().hex[:12]
    env.update(OUT=run_dir, BIN_DIR=os.path.join(exp["dir"], "bin"), PHASES=phases, TOPIC=topic,
               PRODUCER_ARGS=" ".join(shlex.quote(a) for a in producer_args), WORKER_HOSTS=hosts)
    with open(os.path.join(run_dir, "env.txt"), "w") as f:
        f.write("policy=%s stage=%s rep=%s\nphases=%s\nworker_hosts=%s\n" % (policy["spec"], stage, rep, phases, hosts))
        for k in sorted(env):
            if k.startswith("HOLO_"):
                f.write("%s=%s\n" % (k, env[k]))
    log("%s | %s | rep %s | phases %s" % (stage, policy["spec"], rep, phases))
    with open(os.path.join(run_dir, "run_once.log"), "w") as out:
        proc = subprocess.Popen(["bash", os.path.join(HERE, "run_once.sh")],  # bash: works without the exec bit
                                env=env, stdout=out, stderr=subprocess.STDOUT)
        stopped = False
        while proc.poll() is None:
            time.sleep(2)
            if monitor and not stopped and monitor(run_dir):
                open(os.path.join(run_dir, "STOP"), "w").close()
                stopped = True
    status = open(os.path.join(run_dir, "status")).readline().strip() if os.path.exists(
        os.path.join(run_dir, "status")) else "failed: run_once.sh ended without a status (see run_once.log)"

    # The policy must really have run, and the baseline must not run one
    logs = "".join(open(p, errors="replace").read() for p in sorted(
        __import__("glob").glob(os.path.join(run_dir, "worker_*.log"))))
    if status == "ok":
        need = policy.get("REQUIRES_LOG")
        if need and not re.search(need, logs):
            status = "failed: policy %s not active (no %r in the worker logs; is it on this branch?)" % (
                policy["spec"], need)
        if not need:
            for other in list_defs("policies"):
                pat = read_env_file(os.path.join(HERE, "policies", other + ".env")).get("REQUIRES_LOG")
                if pat and re.search(pat, logs):
                    status = "failed: %s is a static run, but the %s policy logged %r" % (policy["spec"], other, pat)
    r = dict(stage=stage, policy=policy["spec"], rep=rep, phases=phases, status=status,
             run_dir=os.path.relpath(run_dir, exp["dir"]), selectivity=pipe["selectivity"],
             settle_secs=exp["settle_secs"], judge=exp["judge"])
    if status != "ok":
        log("  -> %s" % status)
    return r


def save(r, run_dir):
    with open(os.path.join(run_dir, "result.json"), "w") as f:
        json.dump(r, f, indent=1)


# --------------------------------------------------------------------------
# Step 1: capacity
# --------------------------------------------------------------------------

def phases_str(rates, step_secs, warm=None):
    parts = []
    if warm:
        parts.append("%d:%ds" % warm)
    parts += ["%d:%ds" % (r, step_secs) for r in rates]
    return ",".join(parts)


def judge_ramp(exp, pipe, run_dir, skip_first):
    """Verdict of every finished step of a ramp (the warm-up phase skipped)."""
    sink = analyze.read_sink(run_dir)
    steps = []
    for ph in analyze.read_phases(run_dir)[skip_first:]:
        if ph["end"] is None:
            break
        steps.append(analyze.judge_phase(sink, ph, pipe["selectivity"], exp["settle_secs"], exp["judge"]))
    return steps


def ramp_monitor(exp, pipe, skip_first):
    def mon(run_dir):
        phases = analyze.read_phases(run_dir)[skip_first:]
        now = time.time() * 1000
        done = [p for p in phases if p["end"] and now > p["end"] + 2500]
        if not done:
            return False
        sink = analyze.read_sink(run_dir)
        for ph in done:
            if analyze.judge_phase(sink, ph, pipe["selectivity"], exp["settle_secs"], exp["judge"])["verdict"] != "pass":
                return True
        return False
    return mon


def capacity_of(steps):
    """(capacity, lower_bound, first_bad_rate): last passing step before the
    first step that did not pass."""
    good, bad, lower = None, None, False
    for s in steps:
        if s["verdict"] == "pass":
            good = s["rate"]
        else:
            bad = s["rate"]
            lower = s["verdict"] == "invalid"
            break
    if bad is None:
        lower = True  # never failed: the real capacity is higher
    return good, lower, bad


def stage_capacity(exp, pipe, policies):
    caps = {}
    # coarse ramp, once per policy
    for pol in policies:
        rates, r = [], float(exp["capacity_start"])
        while r <= exp["capacity_max"] * 1.0001:
            rates.append(int(round(r, -2 if r >= 1000 else 0)))
            r *= exp["coarse_growth"]
        run_dir = os.path.join(exp["dir"], "runs", "capacity-coarse", slug(pol["spec"]), "rep1")
        # warm-up phase first (not judged): the Kafka consumer needs a few
        # seconds to join, which looks like a latency spike
        warm = (rates[0], exp["fine_warmup_secs"])
        res = do_run(exp, pipe, pol, run_dir, phases_str(rates, exp["step_secs"], warm), "capacity-coarse", 1,
                     ramp_monitor(exp, pipe, 1))
        if res["status"] == "ok" and "steps" not in res:
            res["steps"] = judge_ramp(exp, pipe, run_dir, 1)
            res["capacity"], res["capacity_lower_bound"], res["first_bad"] = capacity_of(res["steps"])
        save(res, run_dir)
        if res["status"] != "ok":
            sys.exit("coarse capacity search of %s failed: %s" % (pol["spec"], res["status"]))
        good, bad = res["capacity"], res["first_bad"]
        if good is None:
            sys.exit("%s did not keep up even at %d rec/s: lower --capacity-start" % (pol["spec"], rates[0]))
        if bad is None:
            log("WARNING: %s kept up up to --capacity-max %d; raise it" % (pol["spec"], rates[-1]))
            bad = good * exp["coarse_growth"]
        log("coarse: %s keeps up at %d, not at %d rec/s" % (pol["spec"], good, bad))
        caps[pol["spec"]] = (good, bad)

    # fine ramp, --reps times per policy, policies interleaved
    for rep in range(1, exp["reps"] + 1):
        for pol in policies:
            good, bad = caps[pol["spec"]]
            lo = 0.8 * good
            n = exp["fine_steps"]
            rates = [int(round(lo + (bad - lo) * k / (n - 1), -1)) for k in range(n)]
            warm = (int(round(0.5 * good, -1)), exp["fine_warmup_secs"])
            run_dir = os.path.join(exp["dir"], "runs", "capacity-fine", slug(pol["spec"]), "rep%d" % rep)
            res = do_run(exp, pipe, pol, run_dir, phases_str(rates, exp["step_secs"], warm), "capacity-fine", rep,
                         ramp_monitor(exp, pipe, 1))
            if res["status"] == "ok" and "steps" not in res:
                res["steps"] = judge_ramp(exp, pipe, run_dir, 1)
                c, lower, _ = capacity_of(res["steps"])
                if c is None:  # even 0.8 x the coarse result failed
                    c, lower = rates[0] * 0.9, False
                    res["note"] = "first fine step failed; capacity set to 0.9 x %d" % rates[0]
                res["capacity"], res["capacity_lower_bound"] = c, lower
            save(res, run_dir)
            log("  capacity %s rep %d: %s" % (pol["spec"], rep, res.get("capacity", res["status"])))


# --------------------------------------------------------------------------
# Step 2: latency at a healthy rate
# --------------------------------------------------------------------------

def stage_latency(exp, pipe, policies):
    if exp.get("latency_rate_given"):
        rate = exp["latency_rate_given"]
    else:
        caps = [r["capacity"] for r in analyze.load_results(exp["dir"])
                if r["stage"] == "capacity-fine" and r["policy"] == exp["baseline"] and r["status"] == "ok" and not r.get("note") and not r.get("capacity_lower_bound")]
        if len(caps) < exp["reps"]:
            sys.exit("need %d finished capacity reps of the baseline %s first (have %d)" % (
                exp["reps"], exp["baseline"], len(caps)))
        rate = exp["healthy_fraction"] * sum(caps) / len(caps)
    rate = int(round(rate, -2 if rate >= 1000 else -1))
    exp["latency_rate"] = rate
    save_exp(exp)
    log("latency stage at %d rec/s" % rate)
    secs = exp["warmup_secs"] + exp["measure_secs"]
    for rep in range(1, exp["reps"] + 1):
        for pol in policies:
            run_dir = os.path.join(exp["dir"], "runs", "latency", slug(pol["spec"]), "rep%d" % rep)
            res = do_run(exp, pipe, pol, run_dir, "%d:%ds" % (rate, secs), "latency", rep)
            if res["status"] == "ok" and "latency" not in res:
                phases = analyze.read_phases(run_dir)
                if not phases or phases[0]["end"] is None:
                    res["status"] = "failed: producer did not finish"
                else:
                    ph = phases[0]
                    t0 = ph["start"] + exp["warmup_secs"] * 1000
                    sink = analyze.read_sink(run_dir)
                    j = analyze.judge_window(sink, t0, ph["end"], ph["achieved"], pipe["selectivity"], exp["judge"])
                    res["judge"] = j
                    res["sustained"] = j["verdict"] == "pass"
                    res["rate"] = rate
                    res["latency"] = analyze.latency_stats(analyze.read_hist(run_dir), t0, ph["end"])
                    if not res["latency"].get("count"):  # sink without histograms
                        res["latency"] = analyze.latency_stats_approx(sink, t0, ph["end"])
                    total = (sink[-1]["total"] if sink else 0) - primed_records(run_dir, pipe)
                    res["delivered_ratio"] = round(total / (ph["sent"] * pipe["selectivity"]), 4) if ph["sent"] else None
                    chk = analyze.read_check(run_dir)
                    res["check_violations"] = chk[0] if chk else None
                    if ph["achieved"] < exp["judge"]["producer_min"] * rate:
                        res["status"] = "failed: producer reached only %.0f rec/s" % ph["achieved"]
            save(res, run_dir)
            if res["status"] == "ok":
                log("  %s rep %d: p50 %s p99 %s ms (sustained: %s)" % (
                    pol["spec"], rep, res["latency"].get("p50_ms"), res["latency"].get("p99_ms"), res["sustained"]))


def primed_records(run_dir, pipe):
    """Records of the priming load (run_once.sh) that reached the sink"""
    try:
        m = re.search(r"records_emitted=(\d+)", open(os.path.join(run_dir, "prime.log")).read())
        return int(int(m.group(1)) * pipe["selectivity"]) if m else 0
    except OSError:
        return 0


# --------------------------------------------------------------------------
# Experiment folder
# --------------------------------------------------------------------------

def slug(s):
    return re.sub(r"[^A-Za-z0-9._-]", "_", s)


def save_exp(exp):
    with open(os.path.join(exp["dir"], "experiment.json"), "w") as f:
        json.dump({k: v for k, v in exp.items() if k != "dir"}, f, indent=1)


def build(exp):
    # go build directly (not make), so the harness works whatever the
    # branch's Makefile looks like
    log("building binaries (go build)")
    out = os.path.join(exp["dir"], "bin")
    os.makedirs(out, exist_ok=True)
    binaries = dict(BINARIES)
    if exp["pipeline"] == "join":
        binaries["joinProducer"] = "./batchExperiments/joinPipeline/producer"
    for b, pkg in binaries.items():
        r = subprocess.run(["go", "build", "-o", os.path.join(out, b), pkg], cwd=REPO, capture_output=True, text=True)
        if r.returncode != 0:
            sys.exit("go build %s failed:\n%s%s" % (pkg, r.stdout[-3000:], r.stderr[-3000:]))


def kv_list(items, what):
    out = {}
    for it in items or []:
        if "=" not in it:
            sys.exit("%s wants KEY=VALUE, got %r" % (what, it))
        k, v = it.split("=", 1)
        out[k] = v
    return out


def new_or_resume(args, kind):
    if args.exp:
        d = os.path.abspath(args.exp)
        exp = json.load(open(os.path.join(d, "experiment.json")))
        exp["dir"] = d
        hw = hardware(exp["nodes"])
        if not same_hardware(hw, exp["hardware"]) and not args.force_hardware:
            sys.exit("this experiment was started on other hardware:\n  then: %s\n  now:  %s\n"
                     "Baselines are only valid on the hardware they ran on: start a new experiment "
                     "(or --force-hardware if you are sure)." % (exp["hardware"]["hosts"], hw["hosts"]))
        exp["retry_failed"] = args.retry_failed
        log("resuming %s" % d)
        return exp
    if not args.pipeline or not args.policy:
        sys.exit("give --pipeline and --policy (or --exp to resume)")
    pipe = load_pipeline(args.pipeline, {k: int(v) for k, v in kv_list(args.par, "--par").items()})
    policies = [args.baseline] + [p for p in args.policy.split(",") if p and p != args.baseline]
    for p in policies:
        load_policy(p)  # check they exist
    if load_policy(args.baseline).get("REQUIRES_LOG"):
        sys.exit("the baseline must be a static policy (static or static:<bytes>)")
    name = args.name or "%s-%s-%s" % (args.pipeline, "+".join(slug(p) for p in policies[1:]) or "static",
                                       datetime.datetime.now().strftime("%Y%m%d-%H%M"))
    d = os.path.abspath(os.path.join(args.results, name))
    if os.path.exists(os.path.join(d, "experiment.json")):
        sys.exit("%s exists: resume it with --exp %s" % (d, d))
    os.makedirs(d, exist_ok=True)
    nodes = args.nodes.split() if args.nodes else []
    exp = dict(
        name=name, kind=kind, created=datetime.datetime.now().isoformat(timespec="seconds"),
        pipeline=args.pipeline, pipeline_description=pipe.get("DESCRIPTION", ""),
        parallelism={o["name"]: o["par"] for o in pipe["ops"]}, par_overrides=kv_list(args.par, "--par"),
        baseline=args.baseline, policies=policies,
        config_overrides=kv_list(args.set, "--set"), extra_env=kv_list(args.env, "--env"),
        nodes=nodes, reps=args.reps,
        capacity_start=args.capacity_start or float(pipe["CAPACITY_START"]),
        capacity_max=args.capacity_max or float(pipe["CAPACITY_MAX"]),
        coarse_growth=args.growth, fine_steps=args.fine_steps, step_secs=args.step_secs,
        fine_warmup_secs=args.fine_warmup_secs, settle_secs=args.settle_secs,
        healthy_fraction=args.healthy, warmup_secs=args.warmup_secs, measure_secs=args.measure_secs,
        latency_rate_given=args.rate,
        judge=dict(analyze.DEFAULT_JUDGE, tolerance=args.tolerance, latency_cap_ms=args.latency_cap_ms),
        command=" ".join(shlex.quote(a) for a in sys.argv),
    )
    for k in exp["extra_env"]:
        if not k.startswith("HOLO_"):
            sys.exit("--env takes HOLO_* variables only (the workers only get those), got %s" % k)
    exp["dir"] = d
    if nodes:
        exp["coord_ip"] = args.coord_ip or resolve("node0")
        exp["node_ips"] = {n: resolve(n) for n in nodes}
    exp["hardware"] = hardware(nodes)
    exp["retry_failed"] = args.retry_failed
    build(exp)
    save_exp(exp)
    log("experiment folder: %s" % d)
    return exp


def cmd_run(args, kind="run"):
    exp = new_or_resume(args, kind)
    pipe = load_pipeline(exp["pipeline"], {k: int(v) for k, v in exp["par_overrides"].items()})
    policies = [load_policy(p) for p in exp["policies"]]
    if kind in ("run", "capacity") and not exp.get("latency_rate_given"):
        stage_capacity(exp, pipe, policies)
    if kind in ("run", "latency"):
        stage_latency(exp, pipe, policies)
    text = analyze.report(exp["dir"])
    print(text)
    log("summary: %s" % os.path.join(exp["dir"], "summary.md"))


def cmd_once(args):
    args.reps = 1
    args.policy = args.policy or "static"
    pol_spec = args.policy
    args.name = args.name or "once-%s-%s-%s" % (args.pipeline, slug(pol_spec), datetime.datetime.now().strftime("%Y%m%d-%H%M%S"))
    exp = new_or_resume(args, "once")
    pipe = load_pipeline(exp["pipeline"], {k: int(v) for k, v in exp["par_overrides"].items()})
    run_dir = os.path.join(exp["dir"], "runs", "once", slug(pol_spec), "rep1")
    r = do_run(exp, pipe, load_policy(pol_spec), run_dir, args.phases, "once", 1)
    save(r, run_dir)
    print("status:", r["status"])
    analyze.describe_run(run_dir)
    print("run folder:", run_dir)


def cmd_list(_args):
    print("Pipelines (scripts/experiments/pipelines/):")
    for p in list_defs("pipelines"):
        d = read_env_file(os.path.join(HERE, "pipelines", p + ".env"))
        print("  %-10s %s" % (p, d.get("DESCRIPTION", "")))
        print("  %-10s operators: %s" % ("", d.get("OPERATORS", "")))
    print("\nPolicies (scripts/experiments/policies/), plus static:<bytes>:")
    for p in list_defs("policies"):
        d = read_env_file(os.path.join(HERE, "policies", p + ".env"))
        print("  %-12s %s" % (p, d.get("DESCRIPTION", "")))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p):
        g = p.add_argument_group("what to test")
        g.add_argument("--pipeline", help="pipeline name (see `list`)")
        g.add_argument("--policy", help="policy to compare with the baseline; several: a,b")
        g.add_argument("--baseline", default="static", help="static baseline: static (BatchSize of config.yaml) "
                       "or static:<bytes> (default static)")
        g.add_argument("--exp", help="resume this experiment folder")
        g.add_argument("--name", help="experiment folder name (default pipeline-policy-time)")
        g.add_argument("--results", default=os.path.join(REPO, "results", "experiments"),
                       help="parent folder of experiments (default results/experiments)")
        g.add_argument("--nodes", default="", help='other CloudLab nodes, e.g. "node1 node2 node3" (empty: '
                       'everything on this machine)')
        g.add_argument("--coord-ip", help="this node's IP on the experiment LAN (default: resolve node0)")
        g.add_argument("--set", action="append", metavar="KEY=VALUE",
                       help="config.yaml override for EVERY policy, e.g. --set MaxBatchSize=131072")
        g.add_argument("--env", action="append", metavar="HOLO_X=V", help="extra HOLO_* variable for every policy")
        g.add_argument("--par", action="append", metavar="OP=N", help="operator parallelism, e.g. --par routeStats=1")
        g = p.add_argument_group("method (defaults are for CloudLab; shrink them for a quick local check)")
        g.add_argument("--reps", type=int, default=3, help="repetitions per policy and stage (default 3)")
        g.add_argument("--capacity-start", type=float, help="first rate of the coarse ramp (default: pipeline file)")
        g.add_argument("--capacity-max", type=float, help="last rate of the coarse ramp (default: pipeline file)")
        g.add_argument("--growth", type=float, default=1.3, help="coarse ramp: rate x this per step (default 1.3)")
        g.add_argument("--fine-steps", type=int, default=6, help="fine ramp: steps from 0.8 x coarse result "
                       "to the first failing coarse rate (default 6)")
        g.add_argument("--step-secs", type=int, default=30, help="seconds per ramp step (default 30)")
        g.add_argument("--settle-secs", type=int, default=10, help="first seconds of a step not judged (default 10)")
        g.add_argument("--fine-warmup-secs", type=int, default=20, help="ramp warm-up, not judged: coarse at the start "
                       "rate, fine at 0.5 x capacity (default 20)")
        g.add_argument("--healthy", type=float, default=0.7, help="latency rate = this x baseline capacity (default 0.7)")
        g.add_argument("--rate", type=float, help="latency stage: use this rate instead (skips the capacity step)")
        g.add_argument("--warmup-secs", type=int, default=30, help="latency run warm-up, not measured (default 30)")
        g.add_argument("--measure-secs", type=int, default=120, help="latency run measured window (default 120)")
        g.add_argument("--tolerance", type=float, default=0.05, help="keeping up = sink rate >= (1 - this) x expected")
        g.add_argument("--latency-cap-ms", type=float, default=2000, help="keeping up = median p50 <= this (default 2000)")
        g.add_argument("--retry-failed", action="store_true", help="when resuming, rerun failed runs")
        g.add_argument("--force-hardware", action="store_true", help="resume on different hardware anyway")

    p = sub.add_parser("run", help="step 1 + step 2 + report (the normal way)")
    common(p)
    p.set_defaults(fn=lambda a: cmd_run(a, "run"))
    p = sub.add_parser("capacity", help="step 1 only")
    common(p)
    p.set_defaults(fn=lambda a: cmd_run(a, "capacity"))
    p = sub.add_parser("latency", help="step 2 only (needs step 1 in the same --exp, or --rate)")
    common(p)
    p.set_defaults(fn=lambda a: cmd_run(a, "latency"))
    p = sub.add_parser("once", help="one run with your own --phases (exploring; not for results)")
    common(p)
    p.add_argument("--phases", required=True, help='e.g. "5000:30s,10000:30s"')
    p.set_defaults(fn=cmd_once)
    p = sub.add_parser("report", help="rewrite summary.md / CSVs / plots of an experiment")
    p.add_argument("exp")
    p.set_defaults(fn=lambda a: print(analyze.report(os.path.abspath(a.exp))))
    p = sub.add_parser("list", help="list pipelines and policies")
    p.set_defaults(fn=cmd_list)

    args = ap.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
