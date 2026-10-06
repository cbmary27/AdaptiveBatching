                                                 DESIGN DOCUMENT - ADAPTIVE BATCHING

## Title: Metric-Driven Adaptive Batching for HoloStream

### **1. Problem statement**

HoloStream currently decides when to flush records downstream using a fixed batch size and timeout, both configured at deployment time. This approach is effective when workload characteristics and downstream processing rates remain stable, but it does not respond to changing runtime conditions. When downstream workers have sufficient capacity, small batches can reduce throughput by increasing per-batch overhead. In contrast, when workers become slower or backpressure increases, large batches and long timeouts can cause records to remain buffered longer, increasing latency. Furthermore, heterogeneous worker processing rates are not reflected in a static batching policy.

This limitation creates a tradeoff between throughput and latency that cannot be addressed effectively with a single fixed configuration. Changes in workload or downstream capacity may therefore require manual parameter tuning. Addressing this problem would benefit HoloStream developers and operators by reducing the need for manual tuning and improving performance across varying runtime conditions. Applications built on HoloStream would benefit from more consistent throughput and latency.

### **2. Proposed Solution**

We propose a two-layer adaptive batching controller, implemented in Go within HoloStream's existing batching code. Instead of using a fixed batch size and timeout, the controller adjusts both at runtime based on observed downstream and upstream conditions. Each downstream worker keeps its own batching state and settings, using HoloStream's existing per-worker downstream structure, so differences in worker processing rates are reflected in how records are batched for each worker.

**Layer 1:** ***Safety Layer (AIMD)*** The first layer will be an Additive-Increase, Multiplicative-Decrease (AIMD) controller, the same idea used in TCP congestion control. While the downstream buffer has enough free space, the controller will increase the batch size gradually. When the buffer starts to fill, it will cut the batch size sharply to relieve backpressure. Minimum and maximum limits on batch size and flush timeout should keep batches from becoming too small to be efficient or so large that records wait too long. If runtime metrics are unavailable or unreliable, the system will fall back to HoloStream's existing static batching settings. This layer is meant to be a simple safety mechanism that the latency layer builds on.

**Layer 2:** ***Latency Layer (PI/PID)*** The second layer will be a feedback controller that tracks recent tail latency (p99) and steers batching toward a target latency. When latency rises above the target, it will move toward smaller batches and shorter timeouts. When there is latency headroom, it will allow larger batches to improve throughput. Its adjustments will always stay within the bounds set by the safety layer, so it can optimize the throughput-latency tradeoff without overriding the safety limits. The latency target, controller gains, and step sizes will be chosen after we measure baseline behavior and test candidate values.

**Overall approach** The system should continuously collect lightweight runtime metrics, including downstream buffer occupancy, upstream buffer pressure, and record latency, and pass them to both layers at regular intervals. The safety layer should react quickly to prevent saturation and stalls, while the latency layer should adjust more gradually toward the target. Together, they should let batching adapt to changes in workload and downstream capacity without manual re-tuning.

**Implementation choices** We will use Go's atomic counters for metric collection because they are cheap to update and keep overhead low, and HdrHistogram to compute latency percentiles efficiently. Experimental results will be analyzed in Python using pandas and matplotlib. AIMD suits the safety layer because it is simple and does not need downstream capacity to be known in advance. The PI/PID layer lets us set a latency goal directly rather than relying on indirect heuristics.

### **3. Expectations**

We expect the proposed solution to improve the overall performance of HoloStream by dynamically adapting the batch flushing mechanism based on the current runtime conditions rather than relying on only fixed batch size and timeout values. Specifically, we would like to see the following: 

- When downstream capacity drops or backpressure is detected, we expect the AIMD layer to reduce the batch size and prevent buffer buildup. Conversely, when downstream processing capacity is available, we expect the AIMD layer to increase the batch size and maintain high throughput without exceeding the predefined limits.
  
- We expect the PI/PID layer to regulate p99 latency by adjusting batching when the latency deviates from the selected target latency, thereby reducing the idle waiting time of records, and at the same time maintain throughput. Throughput is preserved dynamically by scaling the batch capacity between predefined limits, min and max batch size, based on the current runtime metrics from both upstream and downstream components. When downstream backpressure is detected, the system shrinks the batch size to prevent the downstream queue saturation, while at the same time, monitoring upstream buffer pool pressure to prevent upstream producer stalls. Conversely, when downstream processors demonstrate high processing rates and low queue saturation, the system should expand the batch capacity up to the max limit, to preserve maximum system processing capacity.
  
- Overall, we expect the adaptive batching mechanism to achieve a better balance between throughput and latency than what static batching configuration offers, while also keeping the runtime overhead at a minimum.

***Alternative Approach*** - We also considered another alternative approach in which the AIMD layer would retain the same functionality, while the second layer would be akin to a reinforcement learning style technique where different batch size configurations would be tested to find the optimal one. While this approach could potentially adapt to changing workloads and learn effective configurations over time, it would introduce additional overhead with respect to testing different configurations, along with implementation complexity.

### **4. Experimental Plan**

Measurements, simulations, and experiments: We plan to compare our adaptive batching against a grid of static batching configurations. One axis of the grid will range between small to large batch sizes, while the other ranges from short to long timeouts. This will let us compare against both HoloStream's default behavior and the best static settings for each scenario.

We plan to use the following steps:
- Measure static batching across all scenarios to establish reference numbers and use the data from this step to choose control parameters for our adaptive batching.
- Compare adaptive vs static across the scenario grid. Vary only one factor at a time to keep runs managable and controlled. 
- Test response to instantenous changes in stream behavior by suddenly halving downstream speed or doubling input rate. Here we record settling time, overshoot and steady-state error of p99 latency.

> Note: settling time is the total duration required for the system to converge on a steady state after a sudden workload change, steady-state error is the difference between a system's desired performance metric and actual system output after settling time. 

Datasets: We plan to (at least initially) study syntethic workloads rather than an external dataset, since our subject of study is the arrival and processing pattern of the data and not record content. Our generator will produce fixed-size records in three general patterns: steady rate, bursts of data, and slow increasing/deacreasing ramp. We can set the downstream speed by an artificial per-record process delay in each worker. This will allow us to create fast, slow or variable capacity for the incoming data and fast, slow or uniform workers. For each downstream configuration we will find the sustainable throughput and then run each workload at a percentage (such as 50, 80, 90) of that rate. 

Deployment and tools: We initially plan to run experiments on a single machine, tuning and most of the scenerio grid tests will likely run on a team machine. Since streaming systems normally run across machines, we might also repeat key experiments on BU's Shared Computing Cluster (SCC). In the latter case we would place a generator, batching operator and downstream nodes on seperate nodes to observe real network delay. For each run there would be a record of the hardware and Go version used. The tools we plan to use are:
- Go atomic counters to measure throughput and queue lengths
- HdrHistogram to keep track of latency and batch-buffer wait time.
- Go's pprof to monitor CPU utilization
- Python's pandas, numpy, and matplotlib libraries for analysing raw results

How the measurements confirm or deny the hypotheses: We run each configuration a certain repetion of times (between 5 or 10) and report the medians with confidance intervals. Expectations in section 3 of this document determine if the hypotheses pass:
- Latency: the adaptive p99 under slow or variable downstream is at least X% lower any static counterpart. 
- Throughput: adaptive throughput under fast downstream is within Y% of the best static configuration.
- Overhead: metric collection reduces throughput by less than Z%.

A hypothesis is confirmed when the difference holds and the confidence intervals do not overlap. X,Y and Z will need to be determined after baseline characterization of the current system. 

Additional resources: Stage 1 (running locally) needs no extra equipment. For the second stage we would need SCC allocation for a few multi-node jobs. 

### **5. Success Indicators**

***Intermediate Milestones***

- Study and document HoloStream’s existing size-based and timeout-based batching logic and identify an appropriate integration point for adaptive batching.
- We are able to find the optimal run time metrics to base our adaptive batch flushing mechanism on, through tests designed for metric collection on the existing HoloStream batching logic, with minimal overhead. These run time metrics accurately provide an appropriate estimate of system state.
- Identify suitable additive increase and multiplicative decrease factors for the AIMD safety layer through testing.
- Identify and implement a suitable controller variant for latency regulation, and devise a methodology for p99 target selection.
- Determine the appropriate minimum and maximum batch sizes, and flush timeout parameters, based on the selected runtime metrics.
- Validate the design under synthetic workloads representing high and low traffic, fluctuating input rates, downstream backpressure, and worker stragglers.
- Finally, comparing the overall performance of both the regular batching and the adaptive batching through which we will hopefully be able to see a substantial improvement using our design.

We will determine the success of these intermediate milestones through rigorous testing of the system under well designed synthetic workloads, evaluating against the criteria described below.

***A few measures of success could be:-***

- Latency improvements during bottlenecks - Lower latency when downstream processing capacity decreases, by adapting batching to reduce buffer buildup and record waiting time compared to static batching.
- Throughput - Being able to match peak static batching throughput under high volumes of traffic.
- Adaptability - The system can appropriately adjust batch sizes as workload and downstream processing capacity change.
- Overhead - Maintain low overhead from metric collection and adaptive control.
- The controller does not oscillate during convergence of the batch size; i.e., the controller is able to stabilize without excessive fluctuations.

We will be able to label this project a success if all the milestones and measures of success are met successfully, and if our adaptive batching system is able to provide a clear and substantial improvement over static batching.

### **6. Task assignment**
    

    
