                                                 DESIGN DOCUMENT - ADAPTIVE BATCHING

## Title: Metric-Driven Adaptive Batching for HoloStream

### **1. Problem statement**

HoloStream decides when to flush records using a fixed batch size and timeout, configured at deployment time. This approach works when workload characteristics and downstream processing rates remain stable, but does not respond to changing runtime condition. When downstream workers have sufficient capacity, small batches can reduce throughput by increasing per-batch overhead. In contrast, when workers become slower or backpressure increases, large batches and long timeouts can cause records to remain buffered longer, increasing latency. Furthermore, heterogeneous worker processing rates are not reflected in a static batching policy.

This limitation creates a tradeoff between throughput and latency that cannot be addressed effectively with a single fixed configuration. Changes in workload or downstream capacity may therefore require manual parameter tuning. Addressing this problem would benefit HoloStream developers and operators by reducing manual tuning and improving performance across varying conditions. Applications built on HoloStream would benefit from more consistent throughput and latency.

### **2. Proposed Solution**

We propose a two-layer adaptive batching controller, implemented in Go within HoloStream's existing batching code. Instead of using a fixed batch-size and timeout, the controller adjusts both at runtime based on observed downstream and upstream conditions. Each downstream worker keeps its own batching state and settings, using HoloStream's existing per-worker downstream structure, so worker processing rate differences are reflected in per-worker batching.

**Layer 1:** ***Safety Layer (AIMD)*** This layer will be an Additive-Increase, Multiplicative-Decrease (AIMD) controller, similar to TCP congestion control. While the downstream buffer has enough free space, the controller will increase the batch size gradually. When the buffer starts to fill, it will cut the batch size sharply to relieve backpressure. Minimum and maximum batch size and flush timeout limits should prevent inefficiently small batches or excessive record waiting. If runtime metrics are unavailable or unreliable, the system will fall back to HoloStream's existing static batching settings. This layer is meant to be a simple safety mechanism that the latency layer builds on.

**Layer 2:** ***Latency Layer (PI/PID)*** This layer will be a feedback controller that tracks recent tail latency (p99) and steers batching toward a target latency. When latency rises above the target, it will move toward smaller batches and shorter timeouts. When there is latency headroom, it will allow larger batches to improve throughput. Its adjustments will always stay within the bounds set by the safety layer, so it can optimize the throughput-latency tradeoff without overriding the safety limits. The latency target, controller gains, and step sizes will be chosen after we measure baseline behavior and test candidate values.

**Overall approach** The system continuously collects runtime metrics, including downstream buffer occupancy, upstream buffer pressure, and record latency, and uses them to adapt batching to changing workload and downstream capacity. The safety layer reacts quickly to buffer pressure, while the latency layer makes more gradual adjustments toward the target. AIMD is suitable for the safety layer because it is simple and does not require the downstream capacity to be known in advance, while PI/PID allows batching to be adjusted directly toward a target latency.

### **3. Expectations**

We expect the solution to improve HoloStream performance by dynamically adapting batch flushing to runtime conditions rather than relying on fixed batch size and timeout values. Specifically, we would like to see the following: 

- When downstream capacity drops or backpressure is detected, we expect the AIMD layer to reduce the batch size and prevent buffer buildup. When downstream capacity is available, we expect AIMD to increase batch size and maintain throughput within predefined limits.
  
- We expect the PI/PID layer to regulate p99 latency by adjusting batching toward the selected target. Throughput is preserved by scaling batch size within pre defined limit (min and max, reducing it under downstream backpressure to prevent queue saturation, and increasing it when downstream capacity is available.
  
- Overall, we expect the adaptive batching mechanism to achieve a better balance between throughput and latency than what static batching configuration offers, while also keeping the runtime overhead at a minimum.

### **4. Experimental Plan**

**Measurements, simulations, and experiments:** We plan to compare our adaptive batching against a grid of static batching configurations. One axis of the grid will range between small to large batch sizes, while the other ranges from short to long timeouts. This lets us compare HoloStream's default behavior with the best static settings per scenario.

We plan to use the following steps:
- Measure static batching across all scenarios to establish reference numbers and use the data from this step to choose control parameters for our adaptive batching.
- Compare adaptive vs static across the scenario grid. Vary only one factor at a time to keep runs managable and controlled. 
- Test response to sudden stream changes by halving downstream speed or doubling input rate. Here we record settling time, overshoot and steady-state error of p99 latency.

**Datasets:** We plan to study synthetic workloads rather than an external dataset, since we study data arrival and processing patterns, not content. Our generator will produce fixed-size records in three patterns: steady rate, bursts of data, and slow increasing/decreasing ramp. We can set the downstream speed by an artificial per-record process delay in each worker. This will allow us to create fast, slow or variable capacity for the incoming data and fast, slow or uniform workers. For each downstream configuration, we will find sustainable throughput and run each workload at 50/80/90% of that rate. 

**Deployment, tools and resources:** We plan to run experiments on a single team machine, including tuning and most scenario grid tests. Since streaming systems normally run across machines, we might also repeat key experiments on BU's Shared Computing Cluster (SCC). In the latter case we would place a generator, batching operator and downstream nodes on separate nodes to observe real network delay. The tools we plan to use are:

- Go atomic counters to measure throughput and queue lengths
- HdrHistogram to keep track of latency and batch-buffer wait time.
- Go's pprof to monitor CPU utilization
- Python's pandas, numpy, and matplotlib libraries for analysing raw results

**Hypothesis evaluation:** We run each configuration 5–10 times and report medians with confidence intervals. Expectations in section 3 of this document determine if the hypotheses pass:
- *Latency:* the adaptive p99 under slow or variable downstream is at least X% lower any static counterpart. 
- *Throughput:* adaptive throughput under fast downstream is within Y% of the best static configuration.
- *Overhead:* metric collection reduces throughput by less than Z%.

A hypothesis is confirmed when the difference holds and confidence intervals do not overlap. X, Y, and Z will be determined after baseline characterization.

### **5. Success Indicators**

***Intermediate Milestones***

- Study and document HoloStream’s existing size-based and timeout-based batching logic and identify an appropriate integration point for adaptive batching.
- Identify suitable runtime metrics for adaptive batch flushing through testing, while keeping metric collection overhead low.
- Determine suitable AIMD factors for the safety layer through testing.
- Identify and implement a suitable controller variant for latency regulation and devise a methodology for p99 target selection.
- Determine appropriate minimum and maximum batch sizes and flush timeout parameters based on the selected runtime metrics.
- Validate the design under synthetic workloads representing high and low traffic, fluctuating input rates, downstream backpressure, and worker stragglers.
- Compare the overall performance of regular and adaptive batching.

We will evaluate these milestones under well-designed synthetic workloads using the criteria below.

***Measures of Success***

- *Latency improvements during bottlenecks* - Lower latency when downstream processing capacity decreases by reducing buffer buildup and record waiting time compared to static batching.
- *Throughput* - Match peak static batching throughput under high traffic.
- *Adaptability* - Appropriately adjust batch sizes as workload and downstream processing capacity change.
- *Overhead* - Maintain low overhead from metric collection and adaptive control.
- *Stability* - The controller converges without excessive batch-size fluctuations.

The project will be successful if the milestones and success criteria are met and the adaptive batching system provides a clear improvement over static batching.

### **6. Task assignment**

**Midterm Task Assignments:**

Our main focus initially will be researching, instrumenting, and testing the existing HoloStream batching implementation:

- Study the existing size and timeout-based batching logic and identify an integration point for adaptive batching -  ***Everyone***
- Identify and instrument relevant runtime metrics for adaptive batching decisions. We plan to split the testing and analysis of different metric categories across the three members:
   1. Downstream backpressure indicators (output buffer occupancy, downstream queue length) - ***Nandana***
   2. Per-worker metrics (processing rate, throughput, worker-specific consumption rates) - ***Oz***
   3. Latency-related metrics (downstream latency, processing time) - ***Chris***
  
- Implement metric collection and verify that metrics accurately reflect system state under different workloads and downstream conditions. - ***Everyone***

**Final Task Assignments - Implementation:**

Once the relevant metrics have been identified and validated, we'll proceed with implementing the proposed adaptive batching solution based on the results of our midterm evaluation. Our team will work collaboratively on implementation, testing, and evaluation of the final adaptive batching design against the static batching design. More detailed tasks will be assigned to each member as we reach this stage, and will update this document accordingly.

    
