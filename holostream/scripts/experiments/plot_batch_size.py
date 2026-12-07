import csv
import json
import sys
import statistics
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

root = Path(sys.argv[1])

pipelines = {
    "keyby": "KeyBy",
    "mapfilter": "MapFilter",
    "taxi": "Taxi",
}

sizes = [8, 16, 32, 64]

metrics = [
    "capacity_rps",
    "out_rate",
    "p50_ms",
    "p95_ms",
    "p99_ms",
    "mean_ms",
]

summary = []


def read_csv(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def add_stats(row, metric, records):
    values = [
        float(r[metric])
        for r in records
        if r.get(metric) not in ("", None)
    ]

    row[metric + "_mean"] = (
        statistics.mean(values) if values else None
    )
    row[metric + "_std"] = (
        statistics.stdev(values) if len(values) > 1 else None
    )
    row[metric + "_n"] = len(values)


for pipeline in pipelines:
    folder = root / pipeline

    capacity = read_csv(folder / "capacity_runs.csv")
    latency = read_csv(folder / "latency_runs.csv")

    for size in sizes:
        policy = f"static:{size * 1024}"

        cap = [
            r for r in capacity
            if r["policy"] == policy and r["status"] == "ok"
        ]

        lat = [
            r for r in latency
            if r["policy"] == policy and r["status"] == "ok"
        ]

        row = {
            "pipeline": pipeline,
            "batch_size_kib": size,
            "input_rate_rps": lat[0]["rate_rps"] if lat else None,
            "capacity_reps": len(cap),
            "latency_reps": len(lat),
            "sustained_reps": sum(
                r["sustained"] == "True" for r in lat
            ),
            "capacity_lower_bound": any(
                r["lower_bound"] == "True" for r in cap
            ),
            "correctness_violations": sum(
                int(r["check_violations"])
                for r in lat if r["check_violations"]
            ) if pipeline == "taxi" else None,
        }

        # Detect capacity estimates that were not measured.
        estimated = False
        for r in cap:
            result = folder / r["run_dir"] / "result.json"
            data = json.loads(result.read_text())
            if data.get("note"):
                estimated = True

        row["capacity_estimated"] = estimated

        add_stats(row, "capacity_rps", cap)

        for metric in metrics[1:]:
            add_stats(row, metric, lat)

        add_stats(row, "delivered_ratio", lat)

        row["capacity_valid"] = (
            len(cap) == 3
            and not row["capacity_lower_bound"]
            and not estimated
        )

        row["latency_valid"] = (
            len(lat) == 3
            and row["sustained_reps"] == 3
            and row["correctness_violations"] in (None, 0)
        )

        summary.append(row)


with (root / "summary.csv").open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(summary[0]))
    writer.writeheader()
    writer.writerows(summary)


def plot(metric, ylabel, title, filename, validity):
    fig, ax = plt.subplots(figsize=(9, 5))

    for pipeline, label in pipelines.items():
        rows = [r for r in summary if r["pipeline"] == pipeline]

        x = [r["batch_size_kib"] for r in rows]
        y = []
        errors = []

        for r in rows:
            valid = (
                r[validity]
                and r[metric + "_n"] == 3
            )

            y.append(
                r[metric + "_mean"] if valid else float("nan")
            )
            errors.append(
                r[metric + "_std"] if valid else float("nan")
            )

            if not valid:
                print(
                    f"WARNING: {pipeline}, "
                    f"{r['batch_size_kib']} KiB: "
                    f"{metric} omitted from graph; check summary.csv"
                )

        ax.errorbar(
            x, y, yerr=errors,
            marker="o",
            linewidth=2,
            markersize=7,
            capsize=5,
            label=label,
        )

    ax.set_xticks(sizes)
    ax.set_xlabel("Static Batch Size (KiB)")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.legend()
    ax.grid(True, alpha=0.25)

    fig.tight_layout()
    fig.savefig(root / filename, dpi=200)
    plt.close(fig)


plot(
    "capacity_rps",
    "Maximum Sustainable Input Rate (records/s)",
    "Static Batch Size vs. Sustainable Capacity",
    "capacity.png",
    "capacity_valid",
)

plot(
    "p99_ms",
    "P99 Latency (ms)",
    "Static Batch Size vs. P99 Latency",
    "latency.png",
    "latency_valid",
)

plot(
    "out_rate",
    "Sink Throughput (records/s)",
    "Static Batch Size vs. Sink Throughput",
    "throughput.png",
    "latency_valid",
)

print(f"Graphs and summary saved to {root}")
