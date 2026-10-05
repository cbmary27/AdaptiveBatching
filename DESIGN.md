                                                 DESIGN DOCUMENT - ADAPTIVE BATCHING

Title: Metric-Driven Adaptive Batching for HoloStream

1. Problem statement

HoloStream currently decides when to flush records downstream using a fixed batch size and timeout, both configured at deployment time. This approach is effective when workload characteristics and downstream processing rates remain stable, but it does not respond to changing runtime conditions. When downstream workers have sufficient capacity, small batches can reduce throughput by increasing per-batch overhead. In contrast, when workers become slower or backpressure increases, large batches and long timeouts can cause records to remain buffered longer, increasing latency. Furthermore, heterogeneous worker processing rates are not reflected in a static batching policy.

This limitation creates a tradeoff between throughput and latency that cannot be addressed effectively with a single fixed configuration. Changes in workload or downstream capacity may therefore require manual parameter tuning. Addressing this problem would benefit HoloStream developers and operators by reducing the need for manual tuning and improving performance across varying runtime conditions. Applications built on HoloStream would benefit from more consistent throughput and latency.

2. Proposed Solution

SOLUTION 1 : Safety Layer + Latency Controller

We propose a two-layer adaptive batching controller, written in Go and integrated into HoloStream’s existing batching mechanism. The controller will maintain separate state for each downstream worker.

Layer 1: Safety layer (AIMD). Each worker will have its own batch size and timeout. While smoothed output-buffer occupancy remains low, the batch size grows by a fixed step. When occupancy crosses a high threshold, the batch size is halved and the timeout shortened. Hard minimum and maximum bounds prevent the two failure cases identified in the project handout: never flushing and flushing too often. If metric collection fails, the system falls back to the original static size and timeout.

Layer 2: Latency layer (PI/PID). A controller uses sliding-window p99 latency to adjust batch size and timeout toward a target, while remaining within Layer 1’s bounds. Anti-windup logic prevents overshooting.

Why these tools? Go’s sync/atomic counters can collect metrics on the hot path with minimal overhead. We will instrument the downstream output buffer to measure occupancy. EWMA smoothing reduces measurement noise, while HdrHistogram (hdrhistogram-go) provides percentile latency measurements for the controller and evaluation. Go’s pprof will measure CPU and memory usage, while Python with pandas and matplotlib will be used for analysis. AIMD provides a simple approach for adapting to changing downstream capacity without requiring it to be known in advance. The PI/PID layer provides direct control over the latency target.

// ALTERNATIVE
SOLUTION 2: Safety Layer + Learning Optimizer

We propose a two-layer adaptive batching controller, written in Go and integrated into HoloStream’s existing batching mechanism, with separate state for each downstream worker.

Layer 1: Safety layer (AIMD). Each worker will have its own batch size and timeout. While smoothed output-buffer occupancy remains low, the batch size grows by a fixed step. When occupancy crosses a high threshold, the batch size is halved and the timeout is shortened. Hard minimum and maximum bounds prevent never flushing and flushing too often. If metric collection fails, the system falls back to the original static settings.

Layer 2: Learning layer (multi-armed bandit). For each worker, we define a small set of candidate batch size and timeout pairs within the bounds set by Layer 1. A bandit algorithm, using epsilon-greedy with Thompson sampling if time allows, selects a configuration during each decision window. The reward is based on throughput with a penalty for observed latency. Exploration is limited and stops when the safety layer detects backpressure.

Why these tools? Go’s sync/atomic counters can collect metrics on the hot path with minimal overhead. We will instrument the downstream output buffer to measure occupancy, while EWMA smoothing reduces measurement noise. HdrHistogram (hdrhistogram-go) will provide latency percentiles for the controller and evaluation. The bandit can be implemented directly in Go without an ML framework, allowing it to adapt to changing conditions without relying entirely on hand-tuned thresholds. Keeping the bandit within AIMD bounds prevents exploration from pushing the system outside a safe range. We will use pprof for CPU and memory measurements and Python with pandas and matplotlib for analysis.


>> Note to team
First approach is more rule/controller-based. AIMD keeps the system within safe bounds, while PI/PID continuously adjusts batching toward a target latency. It may be more predictable and straightforward to evaluate, but requires choosing controller parameters and a latency target. Second approach is more learning-based. Instead of directly calculating the best batch size, the bandit tries different valid configurations and learns which performs best under current conditions. It could adapt better to changing workloads, but may be more complex to implement and evaluate. AIMD is used in both tho as a safety layer, the second layer changes

3. Expectations
   
4. Experimental Plan
   
5. Success Indicators

6. Task assignment
    
