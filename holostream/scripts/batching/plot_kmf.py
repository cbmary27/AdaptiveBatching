#!/usr/bin/env python3
import argparse
import pandas as pd, numpy as np
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

import os, sqlite3, re, sys
from datetime import datetime

def parse_ts(s):
    s = str(s).split(" m=")[0].strip()
    s2 = re.sub(r"(\.\d{6})\d+", r"\1", s.replace(" ", "T", 1))
    return datetime.fromisoformat(s2).timestamp()

def load(outdir):
    t0 = float(open(os.path.join(outdir, "producer_start.txt")).read().strip())
    rows = []
    db = os.path.join(outdir, "metricCollector.db")
    if os.path.exists(db):
        con = sqlite3.connect(db)
        for op, ts, mt, mv in con.execute("SELECT operator_id,timestamp,metric_type,metric_value FROM metrics"):
            rows.append((parse_ts(ts) - t0, op.split(":")[0], mt, mv))
        con.close()
    sink = os.path.join(outdir, "sink.csv")
    if os.path.exists(sink):
        for line in open(sink):
            q = line.strip().split(",")
            if len(q) != 6: continue
            try:
                t = int(q[0]) / 1000.0 - t0
                rows += [(t, "sink", "p50_ms", float(q[3])), (t, "sink", "p99_ms", float(q[4]))]
            except ValueError:
                pass
    return pd.DataFrame(rows, columns=["t_sec", "source", "metric", "value"])

ap = argparse.ArgumentParser()
ap.add_argument("outdir"); ap.add_argument("png")
ap.add_argument("--initial", type=float, default=180)
ap.add_argument("--spike", type=float, default=35)
ap.add_argument("--total", type=float, default=300)
ap.add_argument("--initial-rate", type=float, default=4000)
ap.add_argument("--spike-rate", type=float, default=12000)
ap.add_argument("--recovery-rate", type=float, default=3000)
a = ap.parse_args()

df = load(a.outdir)
df = df[df.t_sec >= 0]

def series(src, metric, bin_s=1.0):
    s = df[(df.source == src) & (df.metric == metric)]
    if s.empty:
        return pd.Series(dtype=float)
    return s.groupby((s.t_sec // bin_s) * bin_s).value.mean()

t1, t2 = a.initial, a.initial + a.spike
fig, ax = plt.subplots(5, 1, figsize=(12, 15), sharex=True)
fig.suptitle(f"Kafka map-filter, static batching: {a.initial_rate:.0f} -> {a.spike_rate:.0f} -> {a.recovery_rate:.0f} rec/s", fontweight="bold")

def shade(x):
    x.axvspan(0, t1, color="#4472c4", alpha=.08)
    x.axvspan(t1, t2, color="#e04a4a", alpha=.10)
    x.axvspan(t2, a.total, color="#4caf50", alpha=.08)
    x.grid(alpha=.3)
for x in ax: shade(x)

x = ax[0]
x.step([0, t1, t2, a.total], [a.initial_rate, a.spike_rate, a.recovery_rate, a.recovery_rate],
       where="post", ls="--", color="gray", label="offered load")
for src, m, lab, c in [("kafkaSource", "OutputRate", "kafkaSource out", "C0"),
                       ("sink", "InputRate", "sink in", "C3")]:
    s = series(src, m)
    if len(s): x.plot(s.index, s.values, label=lab, color=c)
x.set_ylabel("records/s"); x.set_title("Throughput", loc="left", fontweight="bold"); x.legend(ncol=3, fontsize=8)

x = ax[1]
for m, c in [("p50_ms", "C2"), ("p99_ms", "C1")]:
    s = series("sink", m)
    if len(s): x.plot(s.index, s.values, label=m[:-3], color=c)
x.set_yscale("log"); x.set_ylabel("ms (log)"); x.set_title("End-to-end latency at the sink", loc="left", fontweight="bold"); x.legend(fontsize=8)

x = ax[2]
for op, c in [("filter", "C1"), ("mapper", "C2"), ("sink", "C0")]:
    s = series(op, "IdleRate")
    if len(s):
        v = s.values * (100 if s.max() <= 1.5 else 1)
        x.plot(s.index, 100 - v, label=op, color=c)
x.set_ylabel("busy %"); x.set_title("Operator utilization (100 - idle%)", loc="left", fontweight="bold"); x.legend(fontsize=8)

x = ax[3]
for op, c in [("filter", "C1"), ("mapper", "C2")]:
    s = series(op, "Latency.InputBufferQueueTime")
    if len(s):
        v = s.values / 1e6 if s.max() > 1e5 else s.values
        x.plot(s.index, v, label=f"{op} input queue", color=c)
x.set_ylabel("ms"); x.set_title("Input buffer queue time per stage", loc="left", fontweight="bold"); x.legend(fontsize=8)

x = ax[4]
for op, c in [("filter", "C1"), ("mapper", "C2"), ("kafkaSource", "C3")]:
    s = series(op, "BackpressureRate")
    if len(s): x.plot(s.index, s.values, label=op, color=c)
x.set_ylabel("rate"); x.set_title("Backpressure", loc="left", fontweight="bold"); x.legend(fontsize=8)
x.set_xlabel("seconds since producer start")
x.set_xlim(0, a.total + 15)

last = df.t_sec.max() if len(df) else 0
if last < a.total - 5:
    fig.text(.5, .005, f"WARNING: data ends at {last:.0f}s of {a.total:.0f}s - run was cut short, check logs", color="red", ha="center")
plt.tight_layout(rect=[0, .01, 1, .98])
plt.savefig(a.png, dpi=130)
print("saved", a.png, "data ends at", round(last, 1), "s")
