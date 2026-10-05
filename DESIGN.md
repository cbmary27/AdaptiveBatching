                                                 DESIGN DOCUMENT - ADAPTIVE BATCHING

Title: Metric-Driven Adaptive Batching for HoloStream

1. Problem statement

HoloStream currently decides when to flush records downstream using a fixed batch size and timeout, both configured at deployment time. This approach is effective when workload characteristics and downstream processing rates remain stable, but it does not respond to changing runtime conditions. When downstream workers have sufficient capacity, small batches can reduce throughput by increasing per-batch overhead. In contrast, when workers become slower or backpressure increases, large batches and long timeouts can cause records to remain buffered longer, increasing latency. Furthermore, heterogeneous worker processing rates are not reflected in a static batching policy.

This limitation creates a tradeoff between throughput and latency that cannot be addressed effectively with a single fixed configuration. Changes in workload or downstream capacity may therefore require manual parameter tuning. Addressing this problem would benefit HoloStream developers and operators by reducing the need for manual tuning and improving performance across varying runtime conditions. Applications built on HoloStream would benefit from more consistent throughput and latency.

2. Proposed Solution

SOLUTION 1 : Safety Layer + Latency Controller

We propose a two-layer adaptive batching controller, written in Go inside HoloStream's existing batching code. If the code allows it, each downstream worker would get its own batching settings.

Layer 1: safety layer. A simple controller grows the batch size gradually while the downstream output buffer has room, and cuts it back quickly when the buffer starts filling up. This is an additive-increase, multiplicative-decrease (AIMD) approach, similar to how TCP handles congestion. Minimum and maximum limits keep batches from never flushing or flushing too often, and if metrics become unavailable, the system falls back to the current static settings.

Layer 2: latency layer. On top of this, a feedback controller (PI or PID) watches recent tail latency and nudges batching toward a target, always staying inside the safety layer's limits. The thresholds, step sizes, and controller gains will be chosen after we measure baseline behavior.

Why? We could plan to use Go's atomic counters for metrics because they are cheap to update, a histogram library (HdrHistogram) for latency percentiles, and Python (pandas, matplotlib) for analysis. AIMD is simple and doesn't need downstream capacity to be known in advance, and the PID layer lets us set a latency goal directly.

// ALTERNATIVE
SOLUTION 2: Safety Layer + Learning Optimizer

We propose a two-layer adaptive batching controller, written in Go inside HoloStream's existing batching code. If the code allows it, each downstream worker would get its own batching settings.

Layer 1: safety layer. The same AIMD controller as in Proposal B: batch size grows gradually while the downstream buffer has room and is cut back quickly when it fills, with minimum and maximum limits and a fallback to static settings if metrics fail.

Layer 2: learning layer. On top of this, a multi-armed bandit would choose among a small set of candidate batch size and timeout settings, rewarding the ones that give good throughput without hurting latency. Exploration would stay inside the safety layer's limits and pause when backpressure is detected. The candidate settings, reward weights, and exploration rate will be decided after we measure baseline behavior.

Why? We plan to use Go's atomic counters for metrics because they are cheap to update, and Python (pandas, matplotlib) for analysis. The bandit is small enough to write directly in Go with no extra libraries, and it adapts as the workload changes without hand-tuned thresholds. 


> Note to team:
First approach is more rule/controller-based. AIMD keeps the system within safe bounds, while PI/PID continuously adjusts batching toward a target latency. It may be more predictable and straightforward to evaluate, but requires choosing controller parameters and a latency target. Second approach is more learning-based. Instead of directly calculating the best batch size, the bandit tries different valid configurations and learns which performs best under current conditions. It could adapt better to changing workloads, but may be more complex to implement and evaluate. AIMD is used in both tho as a safety layer, the second layer changes
> Also I did some reading on PID control, a standard feedback method that keeps adjusting a setting to hold a measurement near a target, like cruise control. We could point it at p99 latency, meaning the delay that 99% of records come in under. A third option is a multi-armed bandit, which mostly picks the best setting found so far but sometimes tries others to see if they've improved.

3. Expectations

We expect the proposed solution to improve the overall performance of HoloStream by dynamically adapting the batch flushing mechanism based on the current runtime conditions rather than relying on only fixed batch size and timeout values. Specifically, we would like to see the following: 

- Throughput is preserved dynamically by scaling the batch capacity between predefined limits, min and max batch size, based on the current runtime metrics from both upstream and downstream components. When downstream backpressure is detected, the system shrinks the batch size to prevent the downstream queue saturation, while at the same time, monitoring upstream buffer pool pressure to prevent upstream producer stalls. Conversely, when downstream processors demonstrate high processing rates and low queue saturation, the system should expand the batch capacity up to the max limit, to preserve maximum system processing capacity.

- Similar to the above, we expect the system to preserve latency as well, particularly the p99 latency; we achieve this by ensuring records never sit idle in batching buffers when the input traffic drops or fluctuates.

We expect that we will have the optimal runtime conditions based on which the adaptive batch flushing will be done, configured through metric collection. This should also potentially improve resource usage, such as CPU utilization, particularly when downstream processing rates or workloads change.

//alternative approach to be added
   
4. Experimental Plan
   
5. Success Indicators

Intermediate Milestones - 

- Study and document HoloStream’s existing size-based and timeout-based batching logic and identify an appropriate integration point for adaptive batching.
- We are able to find the optimal run time metrics to base our adaptive batch flushing mechanism on, through tests designed for metric collection on the existing HoloStream batching logic, with minimal overhead. These run time metrics accurately provide an appropriate estimate of system state.
- Identify suitable additive increase and multiplicative decrease factors for the AIMD safety layer through testing.
- //will add a milestone wrt to our approach
- Determine the appropriate minimum and maximum batch sizes, and flush timeout parameters, based on the selected runtime metrics.
- Validate the design under synthetic workloads representing high and low traffic, fluctuating input rates, downstream backpressure, and worker stragglers.
- Finally, comparing the overall performance of both the regular batching and the adaptive batching through which we will hopefully be able to see a substantial improvement using our design.

We will determine the success of these intermediate milestones through rigorous testing of the system under well designed synthetic workloads, evaluating against the criteria described below.

A few measures of success could be:-

- Latency improvements during bottlenecks - Lower latency when downstream processing capacity decreases, by adapting batching to reduce buffer buildup and record waiting time compared to static batching.
- Throughput - Being able to match peak static batching throughput under high volumes of traffic.
- Adaptability - The system can appropriately adjust batch sizes as workload and downstream processing capacity change.
- Overhead - Maintain low overhead from metric collection and adaptive control.

We will be able to label this project a success if all the milestones and measures of success are met successfully, and if our adaptive batching system is able to provide a clear improvement over static batching.

6. Task assignment
    
