import argparse
import subprocess
import sys
from pathlib import Path
from datetime import datetime

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent

parser = argparse.ArgumentParser()
parser.add_argument("--nodes", default="node1 node2 node3 node4")
parser.add_argument("--name", default=None)
args = parser.parse_args()

name = args.name or datetime.now().strftime("batch-size-%Y%m%d-%H%M")
output = ROOT / "results" / "experiments" / name
output.mkdir(parents=True, exist_ok=True)

for pipeline in ["keyby", "mapfilter", "taxi"]:
    print(f"\n===== Testing {pipeline} =====", flush=True)

    experiment = output / pipeline

    command = [sys.executable, str(HERE / "bench.py"), "run"]

    if (experiment / "experiment.json").exists():
        command += ["--exp", str(experiment), "--retry-failed"]
    else:
        command += [
            "--pipeline", pipeline,
            "--baseline", "static:32768",
            "--policy", "static:8192,static:16384,static:65536",
            "--nodes", args.nodes,
            "--results", str(output),
            "--name", pipeline,
            "--reps", "3",
            "--healthy", "0.7",
            "--growth", "1.5",
            "--fine-steps", "5",
            "--step-secs", "20",
            "--settle-secs", "5",
            "--fine-warmup-secs", "15",
            "--warmup-secs", "20",
            "--measure-secs", "60",
            "--set", "EnablePendingBatchTimeout=true",
            "--set", "PendingBatchTimeoutInterval=200ms",
        ]

    subprocess.run(command, cwd=ROOT, check=True)

subprocess.run([
    sys.executable,
    str(HERE / "plot_batch_size.py"),
    str(output)
], check=True)

print(f"\nResults saved to: {output}")
