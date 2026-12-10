#!/usr/bin/env python3
"""Write per_rep_timeline.csv for a spike test: per policy, rep and second,
the sink records and the p50 / p99 latency. spike_figure.py plots it.

spike.py's own timeline.csv merges the reps; the figure shows every rep, so
it needs this file. It reuses spike.py's readers, so the numbers match its
summary.md.

    python3 scripts/figures/spike_per_rep.py results/spike/<name>
"""
import importlib.util
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SPIKE_PY = os.path.join(HERE, "..", "spike", "spike.py")
spec_ = importlib.util.spec_from_file_location("spike_test", SPIKE_PY)
sp = importlib.util.module_from_spec(spec_)
spec_.loader.exec_module(sp)


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    test_dir = sys.argv[1]
    spec = json.load(open(os.path.join(test_dir, "spike.json")))
    out = os.path.join(test_dir, "per_rep_timeline.csv")
    with open(out, "w") as f:
        f.write("policy,rep,second,records,p50_ms,p99_ms\n")
        for pol in spec["policies"]:
            for rep in range(1, spec["reps"] + 1):
                folder = sp.run_folder(test_dir, pol, rep)
                d = sp.inner_run_dir(folder)
                if not d or sp.run_status(folder) != "ok":
                    print("skipping %s rep %d (missing or failed)" % (pol, rep))
                    continue
                r = sp.analyze_run(d)
                if not r:
                    continue
                for s in sorted(r["timeline"]):
                    p = r["timeline"][s]
                    if p:
                        f.write("%s,%d,%d,%d,%s,%s\n" % (pol, rep, s, p["n"], p["p50"], p["p99"]))
    print("wrote", out)


if __name__ == "__main__":
    main()
