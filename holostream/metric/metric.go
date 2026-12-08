package metric

import (
	"context"
	"log"
	"sync/atomic"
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

	inputRateUpdates chan float64

	done chan struct{}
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

	// Team-8: Per batch buffering information
	recordsPerBatch *Average
	bytesPerBatch   *Average
	// Team 8: running totals for the batch size controller. Unlike the
	// metrics above, these are never reset, so the controller reads them
	// once per interval and takes the difference
	bpTotalNs    atomic.Int64 // time spent blocked on a full output buffer
	queueTotalNs atomic.Int64 // time batches waited in the output buffer
	queueBatches atomic.Int64 // number of batches counted in queueTotalNs
	idleTotalNs  atomic.Int64 // Team 8: time spent waiting for input (all inputs empty), sent back to the senders
	// Team 8 (comm off): commented out, not removed
	// commTotalNs  atomic.Int64 // receiving side: sender dequeue -> received and decoded (incl. TCP buffers)
	// commBatches  atomic.Int64 // batches counted in commTotalNs
	// // Team 8: sending side: the communication time of this operator's
	// // outgoing links, as reported back by the receivers (back channel)
	// downCommTotalNs atomic.Int64
	// downCommBatches atomic.Int64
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
		// Team-8
		recordsPerBatch:  NewAverage(),
		bytesPerBatch:    NewAverage(),
		inputRateUpdates: make(chan float64, 1),
		done: make(chan struct{}),
	}
}

// Metric collector routine that periodically reports metrics to coordinator
func (mc *MetricCollector) Run() {
	mc.connectToMetricCollectorService()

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
			close(mc.done)
			return
		default:
			mc.reportMetrics()
		}
	}
}

func (mc *MetricCollector) Terminate() {
	mc.termination <- struct{}{}
}

func (mc *MetricCollector) InputRateUpdates() <-chan float64 {
	return mc.inputRateUpdates
}

func (mc *MetricCollector) Done() <-chan struct{} {
	return mc.done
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

	inputRate := mc.inputRate.Get()

	if inputRate > 0 {
		// Keep the latest sample without blocking metric collection.
		select {
		case mc.inputRateUpdates <- inputRate:
		default:
			select {
			case <-mc.inputRateUpdates:
			default:
			}
			select {
			case mc.inputRateUpdates <- inputRate:
			default:
			}
		}
	}
	metrics := []*pb.MetricData{
		{
			MetricValue: mc.outputRate.Get(), MetricType: "OutputRate",
		},
		{
			MetricValue: inputRate, MetricType: "InputRate",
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

// Update the OutputBufferQueueTime during runtime. This is called every time
// a batch is consumed from the output buffer in Downstream
func (mc *MetricCollector) UpdateOutputBufferQueueTime(queueTime int64) {
	mc.latency.UpdateOutputBufferQueueTime(queueTime)
	mc.queueTotalNs.Add(queueTime) // Team 8
	mc.queueBatches.Add(1)         // Team 8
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
	// Team 8 (comm off): commented out, not removed
	// mc.commTotalNs.Add(duration) // Team 8
	// mc.commBatches.Add(1)        // Team 8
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
	if dur > 0 {
		mc.idleTotalNs.Add(int64(dur)) // Team 8: only while actually waiting
	}
}

// Team 8: running total of the time this task waited for input. The upstream
// senders get it back (load report) and use busy = 1 - idle share
func (mc *MetricCollector) IdleTotalNs() int64 {
	return mc.idleTotalNs.Load()
}

// Increment the backpressure time - waiting for the output buffer to have
// available space. This is called upon pushing work unit into the Collector
func (mc *MetricCollector) UpdateBackpressureTime(dur time.Duration) {
	mc.backpressureRate.Inc(dur)
	mc.bpTotalNs.Add(int64(dur)) // Team 8
}

// Team-8
func (mc *MetricCollector) UpdateBatchFill(numRecords uint64, numBytes uint64) {
	mc.recordsPerBatch.Inc(int64(numRecords))
	mc.bytesPerBatch.Inc(int64(numBytes))
}

// Team 8: the running totals for the batch size controller (see bpTotalNs)
func (mc *MetricCollector) ControllerTotals() (bpNs, queueNs, queueBatches int64) {
	return mc.bpTotalNs.Load(), mc.queueTotalNs.Load(), mc.queueBatches.Load()
}

// Team 8 (comm off): commented out, not removed
// // Team 8: running total of the communication time on the receiving side (sum
// // in ns and number of batches), for the batch size controller
// func (mc *MetricCollector) CommTotals() (commNs, commBatches int64) {
// 	return mc.commTotalNs.Load(), mc.commBatches.Load()
// }
//
// // Team 8: add what a receiver reported back for one outgoing link since its
// // previous report (called by the back channel reader in Downstream)
// func (mc *MetricCollector) UpdateDownstreamComm(commNs, commBatches int64) {
// 	mc.downCommTotalNs.Add(commNs)
// 	mc.downCommBatches.Add(commBatches)
// }
//
// // Team 8: running total of the communication time on the outgoing links (sum
// // in ns and number of batches), for the batch size controller
// func (mc *MetricCollector) DownCommTotals() (commNs, commBatches int64) {
// 	return mc.downCommTotalNs.Load(), mc.downCommBatches.Load()
// }
