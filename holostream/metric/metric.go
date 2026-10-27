package metric

import (
	"context"
	"log"
	"time"

	"github.com/CS-551/HoloStream/internal/buffer"
	pb "github.com/CS-551/HoloStream/internal/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// MetricCollector collects metrics for each deployed task
type MetricCollector struct {

	// Coordinator address
	coordinatorAddr string

	// Metrics reporting interval
	metricsInterval time.Duration

	// Metric collector service connection for this worker
	stream pb.MetricCollectorService_CollectMetricsClient

	// Operator id:worker id
	opWorkerID string

	// If to report source-only metrics
	isSource bool

	// If to report sink-only metrics
	isSink bool

	// Termination signal channel
	termination chan struct{}

	/********* Metrics *********/

	// Input rate (records/sec)
	inputRate *Rate

	// Output rate (records/sec)
	outputRate *Rate

	// Operator latency
	latency *Latency

	// Idle percentage (%): percentage of time spent on waiting for the input.
	// For non-source operators, this is the time spent on waiting for the
	// input buffer to have data. For source operator, this is never updated
	// except KafkaSource, which updates it when waiting for messages from Kafka
	// topic.
	idleRate *Percentage

	// Backpressure percentage (%): percentage of time spent on waiting for the
	// output buffer to have available space
	backpressureRate *Percentage

	//C: adding % flush rates per size and timeout
	// Size flush rate (batches/sec): batches flushed because they were full
	sizeFlushRate *Rate

	// Timer flush rate (batches/sec): batches flushed by the pending batch
	timerFlushRate *Rate

	// Input and output buffer occupancy (fraction of capacity, 0-1), one
	// entry per upstream/downstream connection
	occupancy *occupancyTracker

	// Team-8: Per batch buffering information
	recordsPerBatch *Average
	bytesPerBatch   *Average
}

func NewMetricCollector(
	metricsInterval time.Duration,
	coordinatorAddr string,
	isSource bool,
	isSink bool,
	opWorkerID string,
) *MetricCollector {

	return &MetricCollector{
		opWorkerID:       opWorkerID,
		metricsInterval:  metricsInterval,
		coordinatorAddr:  coordinatorAddr,
		isSource:         isSource,
		isSink:           isSink,
		termination:      make(chan struct{}, 2), // non-blocking channel
		inputRate:        NewRate(metricsInterval),
		outputRate:       NewRate(metricsInterval),
		latency:          NewLatency(),
		idleRate:         NewPercentage(metricsInterval),
		backpressureRate: NewPercentage(metricsInterval),
		//Added new
		sizeFlushRate:  NewRate(metricsInterval),
		timerFlushRate: NewRate(metricsInterval),
		occupancy:      &occupancyTracker{},
		// Team-8
		recordsPerBatch: NewAverage(),
		bytesPerBatch:   NewAverage(),
	}
}

// Metric collector routine that periodically reports metrics to coordinator
func (mc *MetricCollector) Run() {
	mc.connectToMetricCollectorService()

	// Sample buffer occupancy until this collector terminates
	stopSampling := make(chan struct{})
	defer close(stopSampling)
	go mc.sampleBufferOccupancy(stopSampling)

	for {
		time.Sleep(mc.metricsInterval)
		select {
		// First check termination signal for graceful shutdown
		case <-mc.termination:
			log.Printf(
				"Metric collector on task %s (op:workerId) is terminating\n",
				mc.opWorkerID,
			)
			terminationMsg, err := mc.stream.CloseAndRecv()
			if terminationMsg.Message != "Metric collector shutdown received" ||
				err != nil {
				log.Fatalln(
					"Failed to terminate metric collector service:",
					err,
				)
			}
			return
		default:
			mc.reportMetrics()
		}
	}
}

func (mc *MetricCollector) Terminate() {
	mc.termination <- struct{}{}
}

func (mc *MetricCollector) connectToMetricCollectorService() {
	conn, err := grpc.NewClient(
		mc.coordinatorAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf("Failed to connect to the coordinator: %v", err)
	}

	client := pb.NewMetricCollectorServiceClient(conn)
	stream, err := client.CollectMetrics(context.Background())
	if err != nil {
		log.Fatalf("Failed to create stream to the coordinator: %v", err)
	}

	mc.stream = stream
}

func (mc *MetricCollector) reportMetrics() {
	metrics := mc.collectMetrics()
	msg := &pb.MetricBatch{
		OperatorId: mc.opWorkerID,
		Metrics:    metrics,
	}

	if err := mc.stream.Send(msg); err != nil {
		log.Printf("Failed to send metric message: %v\n", err)
	}
}

func (mc *MetricCollector) collectMetrics() []*pb.MetricData {

	metrics := []*pb.MetricData{
		{
			MetricValue: mc.outputRate.Get(), MetricType: "OutputRate",
		},
		{
			MetricValue: mc.inputRate.Get(), MetricType: "InputRate",
		},
		{
			MetricValue: mc.latency.OutputBufferQueueTime.Get(), MetricType: "Latency.OutputBufferQueueTime",
		},
		{
			MetricValue: mc.latency.ProcessingTime.Get(), MetricType: "Latency.ProcessingTime",
		},
		{
			MetricValue: mc.latency.CommunicationTime.Get(), MetricType: "Latency.CommunicationTime",
		},
		{
			MetricValue: mc.idleRate.Get(), MetricType: "IdleRate",
		},
		{
			MetricValue: mc.backpressureRate.Get(), MetricType: "BackpressureRate",
		},
		{
			MetricValue: mc.recordsPerBatch.Get(),
			MetricType:  "Batch.RecordsPerBatch",
		},
		{
			MetricValue: mc.bytesPerBatch.Get(),
			MetricType:  "Batch.BytesPerBatch",
		},
	}

	sizeFlushRate := mc.sizeFlushRate.Get()
	timerFlushRate := mc.timerFlushRate.Get()
	sizeFlushFraction := -1.0
	if sizeFlushRate >= 0 || timerFlushRate >= 0 {
		sizeFlushes := max(sizeFlushRate, 0)
		timerFlushes := max(timerFlushRate, 0)
		sizeFlushFraction = sizeFlushes / (sizeFlushes + timerFlushes)
	}
	metrics = append(metrics,
		&pb.MetricData{MetricValue: sizeFlushRate, MetricType: "SizeFlushRate"},
		&pb.MetricData{MetricValue: timerFlushRate, MetricType: "TimerFlushRate"},
		&pb.MetricData{MetricValue: sizeFlushFraction, MetricType: "SizeFlushFraction"},
	)

	// Average and max occupancy of every input/output buffer
	for _, v := range mc.occupancy.getAndReset() {
		metrics = append(metrics,
			&pb.MetricData{MetricValue: v.avg, MetricType: v.name + ".Avg"},
			&pb.MetricData{MetricValue: v.max, MetricType: v.name + ".Max"},
		)
	}

	// Check for source only metrics
	if mc.isSource {
		metrics = append(metrics, &pb.MetricData{
			MetricValue: mc.latency.KafkaQueueTime.Get(),
			MetricType:  "Latency.KafkaQueueTime",
		})
	} else {
		metrics = append(metrics, &pb.MetricData{
			MetricValue: mc.latency.InputBufferQueueTime.Get(),
			MetricType:  "Latency.InputBufferQueueTime",
		})
	}

	// Print out sink input rate for runtime monitoring purposes
	if mc.isSink {
		log.Printf("Sink input rate: %f\n", metrics[1].MetricValue)
	}

	return metrics
}

/******************************************************************************
			   Exposed APIs by MetricCollector to update metrics
******************************************************************************/

// Update the InputRate during runtime. This is called before ProcessBatch()
// in main routine
func (mc *MetricCollector) UpdateInputRate(workUnit buffer.WorkUnit) {

	// Convert buffer.WorkUnit to BatchWorkUnit
	batchWorkUnit := getBatchWorkUnit(workUnit)
	mc.inputRate.Inc(batchWorkUnit.GetNumRecords())
}

// Update the OutputRate during runtime. This is called every time a batch is
// pushed into the output buffer
func (mc *MetricCollector) UpdateOutputRate(workUnit buffer.WorkUnit) {

	// Convert buffer.WorkUnit to BatchWorkUnit
	batchWorkUnit := getBatchWorkUnit(workUnit)
	mc.outputRate.Inc(batchWorkUnit.GetNumRecords())
}

// Update the SizeFlushRate during runtime. This is called every time a full
// batch is pushed into the output buffer
func (mc *MetricCollector) UpdateSizeFlush() {
	if mc == nil {
		return
	}
	mc.sizeFlushRate.Inc(1)
}

// Update the TimerFlushRate during runtime. This is called every time a
// pending batch is pushed into the output buffer by the timeout
func (mc *MetricCollector) UpdateTimerFlush() {
	if mc == nil {
		return
	}
	mc.timerFlushRate.Inc(1)
}

// Update the OutputBufferQueueTime during runtime. This is called every time
// a batch is consumed from the output buffer in Downstream
func (mc *MetricCollector) UpdateOutputBufferQueueTime(queueTime int64) {
	mc.latency.UpdateOutputBufferQueueTime(queueTime)
}

// Record the timestamp when a batch is pulled from the input buffer.
// This method is called right before starting to process a batch,
// for example, before invoking ProcessBatch().
func (mc *MetricCollector) UpdateBatchPullTime(pullTime time.Time) {
	mc.latency.InputBufferPullTime = pullTime
}

// Calculate and record the processing latency for a batch.
// This method is called once the batch has been processed and pushed
// to the output buffer. The latency is computed as the time difference between
// two consecutive batch pulls (e.g., the time between ProcessBatch() and next
// GetWorkUnit()).
func (mc *MetricCollector) UpdateProcessingLatency() {
	if mc.latency.InputBufferPullTime.IsZero() {
		// Skip latency calculation if the batch pull time was not recorded.
		return
	}
	mc.latency.UpdateProcessingTime(
		time.Since(mc.latency.InputBufferPullTime).Nanoseconds(),
	)
	mc.latency.InputBufferPullTime = time.Time{}
}

// Update the communication latency for a batch. This method is called
// when the batch is deserialized from network and ready for input buffer.
func (mc *MetricCollector) UpdateCommunicationLatency(duration int64) {
	mc.latency.UpdateCommunicationTime(duration)
}

// Update the input buffer queue time. This method is called when a batch
// is pulled from the input buffer for processing. The queue time is computed
// as the time difference between the current time and the time when the
// batch was inserted into the input buffer.
func (mc *MetricCollector) UpdateInputBufferQueueTime(
	workunit buffer.WorkUnit,
) {

	// Convert buffer.WorkUnit to BatchWorkUnit
	batchWorkUnit := getBatchWorkUnit(workunit)
	insertTime := batchWorkUnit.GetInputBufferInsertTime()
	mc.latency.UpdateInputBufferQueueTime(time.Since(insertTime).Nanoseconds())
}

// Update the Kafka source input buffer queue time. This method is called
// when a record is pulled from the Kafka topic for processing. The queue time
// is computed as the time difference between the current time and the time
// when the record was inserted into the Kafka topic.
func (mc *MetricCollector) UpdateKafkaQueueTime(
	duration int64,
) {
	mc.latency.UpdateKafkaQueueTime(duration)
}

// Increment the idle time - waiting for the input buffer to have data.
func (mc *MetricCollector) UpdateIdleTime(dur time.Duration) {
	mc.idleRate.Inc(dur)
}

// Increment the backpressure time - waiting for the output buffer to have
// available space. This is called upon pushing work unit into the Collector
func (mc *MetricCollector) UpdateBackpressureTime(dur time.Duration) {
	mc.backpressureRate.Inc(dur)
}

// Register an input buffer so its occupancy is reported. Called once per
// upstream connection when the Upstream is created
func (mc *MetricCollector) RegisterInputBuffer(
	connName string,
	buf CountableBuffer,
	capacity int64,
) {
	if mc == nil {
		return
	}
	mc.occupancy.register("InputBufferOccupancy["+connName+"]", buf, capacity)
}

// Register an output buffer so its occupancy is reported. Called once per
// downstream connection when the Downstream is created
func (mc *MetricCollector) RegisterOutputBuffer(
	connName string,
	buf CountableBuffer,
	capacity int64,
) {
	if mc == nil {
		return
	}
	mc.occupancy.register("OutputBufferOccupancy["+connName+"]", buf, capacity)
}

// Sampler routine: samples all registered buffers until stop is closed
func (mc *MetricCollector) sampleBufferOccupancy(stop <-chan struct{}) {
	ticker := time.NewTicker(occupancySampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			mc.occupancy.sample()
		}
	}
}

// Team-8
func (mc *MetricCollector) UpdateBatchFill(numRecords uint64, numBytes uint64) {
	mc.recordsPerBatch.Inc(int64(numRecords))
	mc.bytesPerBatch.Inc(int64(numBytes))
}
