# Experiment Results

## Static Batch Size

Directory: `static_batch_size/`

Comparison of fixed batch sizes of 8, 16, 32 and 64 KiB
with a fixed pending batch timeout of 200 ms.

Pipelines:
- MapFilter
- KeyBy
- Taxi
- Join
- Skew (HOLO_AGG_WORK=300)

The aggregate CSV and figures cover all five pipelines.
The original three-pipeline aggregate is preserved separately.

MapFilter's additional capacity retest is stored under
`mapfilter/capacity_retest/`.

Lower-bound capacity measurements should not be interpreted
as confirmed maximum sustainable capacities. In particular,
the Join and Skew 16 KiB measurements require caution.

## Adaptive Timeout

Directory: `adaptive_timeout/`

Comparison of fixed 200 ms timeout and adaptive timeout
(10-200 ms), using a fixed 32 KiB batch size.

Pipelines:
- Taxi
- Join
- Skew (HOLO_AGG_WORK=300)

Each pipeline contains:
- capacity_latency/: Sustainable capacity and healthy-rate latency
- rampdown/: Latency and throughput under decreasing input rates
- spike/: Latency and throughput under sudden workload increases

Join's additional capacity extension is retained separately.

Join and Skew spike summaries combine three successful
repetitions per policy, including retries. Run provenance
and failed execution statuses are retained in run_history.json.

## Reproducibility

- summary.md: Methodology and summarized measurements
- CSV files: Numerical measurements
- PNG files: Generated figures
- experiment.json / spike.json: Experiment settings
- result.json: Individual run results and execution status
- config.yaml: Runtime configuration
- env.txt: Environment settings

Compiled binaries and full execution logs are excluded.
Original raw experiment data remains on CloudLab.

Source revisions and local code changes recorded in experiment
metadata should be considered when reproducing the results.
