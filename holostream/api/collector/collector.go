package collector

import (
	"fmt"
	"log"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	ta "github.com/CS-551/HoloStream/api/timestampAssigner"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/configuration"
	pb "github.com/CS-551/HoloStream/internal/grpc"
	"github.com/CS-551/HoloStream/internal/network"
	"github.com/CS-551/HoloStream/internal/supplier"
	"github.com/CS-551/HoloStream/internal/utils"
	"github.com/CS-551/HoloStream/internal/watermark"
	"github.com/CS-551/HoloStream/metric"
)

// Collector defines and manages all downstream-related structure of the
// operator, including output buffers, output network routines, data
// distribution pattern, and encoder etc.

type Collector interface {

	// Setup collector during runtime
	Setup(*utils.OperatorSetupParas)

	// Handle the generated record of the operator
	// Push it into the output buffer
	Emit(tuple.Tuple)

	// Pause the emit()
	PauseEmit()

	// Resume the emit()
	ResumeEmit()

	// Update downstream routing. Input:
	// 1. new downstream tasks to connect
	// 2. old downstream tasks to remove
	// 3. updated routing table
	UpdateRouting(
		[]*pb.DownstreamInfo,
		[]*pb.DownstreamInfo,
		*pb.SerializedKeyLookupTable,
	)

	// Terminate outbound connections and clean up
	Terminate()

	// Broadcast the watermark to all downstreams
	BroadcastWatermark(*buffer.Watermark, bool)

	// Set the watermark generator
	SetTsAssignerAndWatermarkGenerator(
		ta.TimestampAssignerAPI,
		*watermark.PeriodicWatermarkGenerator,
	)

	// Get the watermark generator
	GetWatermarkGenerator() *watermark.PeriodicWatermarkGenerator

	// Get the timestamp assigner
	GetTsAssigner() (ta.TimestampAssignerAPI, bool)

	// Set the current timestamp
	SetCurrentTimestamp(int64)

	// Construct a SubSupplier for the downstream operator
	ConstructSubSupplier() supplier.SubSupplier

	SetPendingBatchTimeout(time.Duration) error
}

// Common fields owned by all collectors
type CollectorBase[T tuple.Tuple] struct {

	// Lock for Collector structures
	// Please see issue #36 for Collector concurrent access pattern
	sync.Mutex

	// Copy of name of the current operator for logging purposes
	OperatorName string

	// Store the global config
	Config *configuration.Configuration

	// Team 8: Added PendingBatchTimeout - how long a batch waits after its first record
	// Per-collector copy of the timeout that can be changed while the job runs
	// The shared Config value is never modified
	// Always read and written under the collector lock 
	PendingBatchTimeout time.Duration

	// Downstreams: mapping from workerId to Downstream structure
	Downstreams map[uint16]*network.Downstream[T]

	// Encoding function
	Encoder network.TupleEncoder

	// Size function
	GetSize network.TupleSizer

	// If the Collector is paused by stop-and-restart protocol
	Paused bool

	// Watermark generator
	WatermarkGenerator *watermark.PeriodicWatermarkGenerator

	// Timestamp assigner
	TimestampAssigner *ta.TimestampAssigner[T]

	// The timestamp that will be assigned to the emitted record
	// when calling Emit()
	CurrentTimestamp int64

	// Pointer to the MetricCollector. This is used to update output related
	// metrics during runtime
	MetricCollector *metric.MetricCollector

	// Team 8 addition
	// This is the collector's own batch size and limit in bytes
	batchSize atomic.Int64
	//new
	fill fillStats
}

// Constructor called at compile time
func NewCollectorBase[T tuple.Tuple](
	operatorName string,
) *CollectorBase[T] {

	// Create the Encoding function based on type T
	var zero T
	encoder := network.CreateEncoder(reflect.TypeOf(zero).Elem())
	// Create the Size function based on type T
	sizer := network.CreateSizer(reflect.TypeOf(zero).Elem())

	return &CollectorBase[T]{
		Encoder:          encoder,
		GetSize:          sizer,
		CurrentTimestamp: -1,
		OperatorName:     operatorName,
	}
}

// Runtime setup
func (c *CollectorBase[T]) SetupCollectorBase(
	operatorName string,
	downstreamInfoList []*pb.DownstreamInfo,
	config *configuration.Configuration,
	metricCollector *metric.MetricCollector,
) {

	if metricCollector == nil {
		log.Println("[info] No metric collector is configured")
	}
	c.OperatorName = operatorName

	// Initialize the downstream structures
	downstreams := make(
		map[uint16]*network.Downstream[T],
		len(downstreamInfoList),
	)

	for _, downstreamInfo := range downstreamInfoList {

		log.Printf(
			"[Task %s INFO] Connecting to downstream %s",
			c.OperatorName,
			downstreamInfo.String(),
		)

		downstream := network.NewDownStream[T](
			downstreamInfo.DataPlaneAddr,
			config,
			metricCollector,
			c.OperatorName,
		)
		downstreams[uint16(downstreamInfo.WorkerId)] = downstream
	}

	c.Config = config
	c.batchSize.Store(config.BatchSize) // Start at config value

	// Team 8: Initial timeout is copied from the config once at setup
	// Later changes go through SetPendingBatchTimeout.
	c.PendingBatchTimeout = config.PendingBatchTimeoutInterval

	c.Downstreams = downstreams
	c.MetricCollector = metricCollector
	c.startFillLog()

	// Start output network routines
	c.startOutputNetworkRoutines()

	// Team 8: TEST ONLY - batch size schedule (off unless HOLO_BATCH_SCHEDULE
	// is set)
	c.startTestBatchSchedule()
}

/******************************************************************************
					Base implementation of interface methods
******************************************************************************/

// Implement the ResumeEmit() method
// PauseEmit() is implemented in Collector implementations
func (c *CollectorBase[T]) ResumeEmit() {

	// Reset the flag
	c.Paused = false

	// Release the lock to allow other accesses to Collector
	c.Unlock()

	log.Println("Collector resumed")
}

// Implement the SetTsAssignerAndWatermarkGenerator() method
// Set tsAssigner and watermark generator to source if configured
func (c *CollectorBase[T]) SetTsAssignerAndWatermarkGenerator(
	tsAssignerAPI ta.TimestampAssignerAPI,
	wmGenerator *watermark.PeriodicWatermarkGenerator,
) {

	// Convert the interface to the actual type
	tsAssigner, ok := tsAssignerAPI.(*ta.TimestampAssigner[T])
	if !ok {
		log.Fatalf(
			"[error] Invalid timestamp assigner type: %T\n",
			tsAssignerAPI,
		)
	}

	c.WatermarkGenerator = wmGenerator
	c.TimestampAssigner = tsAssigner
}

// Implement the GetWatermarkGenerator() method
func (c *CollectorBase[T]) GetWatermarkGenerator() *watermark.PeriodicWatermarkGenerator {
	return c.WatermarkGenerator
}

// Implement the GetTsAssigner() method
func (c *CollectorBase[T]) GetTsAssigner() (ta.TimestampAssignerAPI, bool) {

	if c.TimestampAssigner == nil {
		return nil, false
	}

	return c.TimestampAssigner, true
}

// Implement the SetCurrentTimestamp() method
// Update the current timestamp of the collector
func (c *CollectorBase[T]) SetCurrentTimestamp(timestamp int64) {
	c.CurrentTimestamp = timestamp
}

func (c *CollectorBase[T]) ConstructSubSupplier() supplier.SubSupplier {
	return supplier.NewRoundRobinSubSupplier[T](c.OperatorName)
}

/******************************************************************************
						   Common utils for all collectors
******************************************************************************/

// Start all network routines to consume output buffers
func (c *CollectorBase[T]) startOutputNetworkRoutines() {

	// TODO 1: Add configurable network routines - now 1 per downstream
	// TODO 2: Track all started go routines and add graceful termination

	// Start all output network routines
	for _, downstream := range c.Downstreams {
		go downstream.ConsumeOutputBuffer(c.Encoder, false)
	}
}

// Connect to new downstreams during re-config
func (c *CollectorBase[T]) connectToNewDownstreamsHelper(
	newDownstreamList []*pb.DownstreamInfo,
) {

	for _, ds := range newDownstreamList {

		// Create a new downstream
		newDownstream := network.NewDownStream[T](
			ds.DataPlaneAddr,
			c.Config,
			c.MetricCollector,
			c.OperatorName,
		)
		// Team 8: every channel follows the collector's size after rescaling
		newDownstream.BatchSize.Store(c.batchSize.Load())

		go newDownstream.ConsumeOutputBuffer(c.Encoder, false)

		// Add the new downstream to the map
		_, ok := c.Downstreams[uint16(ds.WorkerId)]
		if ok {
			log.Fatalf(
				"[error] Worker %d already exists in downstreams\n",
				ds.WorkerId,
			)
		}
		c.Downstreams[uint16(ds.WorkerId)] = newDownstream
	}
}

// Remove existing downstreams
func (c *CollectorBase[T]) removeDownstreamsHelper(
	downstreamsToRemove []*pb.DownstreamInfo,
) {

	for _, ds := range downstreamsToRemove {

		workerId := uint16(ds.WorkerId)

		// Get the downstream to be removed
		downstream, ok := c.Downstreams[workerId]
		if !ok {
			log.Fatalf(
				"[error] Worker %d not found in downstreams\n",
				ds.WorkerId,
			)
		}

		// Terminate the downstream connection
		downstream.PushToBuffer(buffer.NewTerminationSignal())

		// Remove from the map
		delete(c.Downstreams, workerId)
	}
}

// Terminate downstream connections and clean up
func (c *CollectorBase[T]) terminate() {
	c.fill.stopped.Store(true)
	// Broadcast termination signal to all ouptut buffers -> the network
	// routines will eventually terminate downstrea connections
	for _, downstream := range c.Downstreams {
		downstream.PushToBuffer(buffer.NewTerminationSignal())
	}
}

// Broadcast the drainingBarrier to all downstreams
func (c *CollectorBase[T]) broadcastDrainBarrier() {

	for _, downstream := range c.Downstreams {
		downstream.PushToBuffer(buffer.NewDrainBarrier())
	}
	log.Println("DrainBarrier sent to all downstreams...")
}

// Broadcast the watermark to all downstreams
func (c *CollectorBase[T]) broadcastWatermarkHelper(wm *buffer.Watermark) {

	for _, downstream := range c.Downstreams {
		downstream.PushToBuffer(wm)
	}

	if c.Config.WatermarkDebug {
		log.Printf(
			"[Watermark info] Broadcast %d sent to all downstreams...\n",
			wm.Timestamp,
		)
	}
}

// Team 8: Fallback cap on how long the timeout routine sleeps when MinPendingBatchTimeout is not configured
const defaultTimeoutPollCap = 10 * time.Millisecond

// Never sleep less than this, to avoid spinning when a deadline is imminent
const minTimeoutSleep = time.Millisecond

// Team 8: Added validatePendingBatchTimeout
// Validates a requested pending batch timeout. Rejects non-positive values and values outside the Min/Max bounds
// A bound of 0 means "not configured" and is not enforced.
func validatePendingBatchTimeout(d, minTimeout, maxTimeout time.Duration) error {

	if d <= 0 {
		return fmt.Errorf("pending batch timeout must be positive, got %v", d)
	}
	if minTimeout > 0 && d < minTimeout {
		return fmt.Errorf("pending batch timeout %v is below minimum %v", d, minTimeout)
	}
	if maxTimeout > 0 && d > maxTimeout {
		return fmt.Errorf("pending batch timeout %v is above maximum %v", d, maxTimeout)
	}
	return nil
}

// Team 8: Added remainingTimeout. Computes the time left before a batch is due 
// (FirstRecordTime + timeout - now). <= 0 means the batch is already overdue.
func remainingTimeout(
	firstRecordTime, now time.Time,
	timeout time.Duration,
) time.Duration {
	return timeout - now.Sub(firstRecordTime)
}

// Team 8: Added SetPendingBatchTimeout, change the pending batch timeout while collector is running
// Validates the new timeout, then applies it under the collector lock
// Takes effect for batches that are already waiting. No batch is flushed, moved or dropped by the call itself.
// deadline is FirstRecordTime + the new timeout
func (c *CollectorBase[T]) SetPendingBatchTimeout(d time.Duration) error {

	err := validatePendingBatchTimeout(
		d,
		c.Config.MinPendingBatchTimeout,
		c.Config.MaxPendingBatchTimeout,
	)
	if err != nil {
		return err
	}

	c.Lock()
	c.PendingBatchTimeout = d
	c.Unlock()
	return nil
}

// Team 8: Added timeoutFor
// returns the timeout for a downstream channel
// Currently one value per collector. Extension point for per-channel timeouts
func (c *CollectorBase[T]) timeoutFor(workerID uint16) time.Duration {
	return c.PendingBatchTimeout
}

// Original timer routine (the default): every PendingBatchTimeoutInterval,
// flush all pending batches. Used unless EnableAdaptiveTimeoutController is on,
// so static and the batch size controllers keep the timer they were measured with.
func (c *CollectorBase[T]) monitorTimerTimeout(
	flushPendingBatchExecutor func(),
) {

	log.Println("[info] Pending batch timeout is enabled")
	timeoutInterval := c.Config.PendingBatchTimeoutInterval

	// Periodically triggers timeout
	for {
		time.Sleep(timeoutInterval)

		// Timer timeout is synchronized
		c.Lock()

		// Flush the pending batch
		flushPendingBatchExecutor()

		c.Unlock()
	}
}

// Team 8: monitorExpiredTimeout (used only with EnableAdaptiveTimeoutController)
// Instead of flushing all pending batches every fixed interval,
// only batches past their deadline are flushed, then sleeps until the next deadline
// No timer is created or cancelled per batch
// The executor returns the time left until the earliest
// remaining deadline and whether any non-empty batch is still pending.
//
// The routine never sleeps longer than MinPendingBatchTimeout, so a decrease
// of the timeout is noticed within that time, and a batch that starts right
// after a wake-up is checked at most that late

func (c *CollectorBase[T]) monitorExpiredTimeout(
	flushExpiredExecutor func(now time.Time) (time.Duration, bool),
) {

	log.Println("[info] Pending batch timeout is enabled (per-batch deadlines, adaptive timeout controller)")

	pollCap := c.Config.MinPendingBatchTimeout
	if pollCap <= 0 {
		pollCap = defaultTimeoutPollCap
	}

	for {
		// Timer timeout is synchronized
		c.Lock()
		remaining, hasPending := flushExpiredExecutor(time.Now())
		c.Unlock()

		sleep := pollCap
		if hasPending && remaining < sleep {
			sleep = remaining
		}
		if sleep < minTimeoutSleep {
			sleep = minTimeoutSleep
		}
		time.Sleep(sleep)
	}
}

// Watermark generator routine for source
func (c *CollectorBase[T]) startWatermarkGenerator(
	broadcastWatermarkExecutor func(*buffer.Watermark, bool),
) {

	interval := c.WatermarkGenerator.PeriodicInterval

	// Periodically triggers watermark generation
	for {

		time.Sleep(interval)

		// Calculate current watermark in a synchronized manner
		// CurrentMaxTime of the watermark generator can be concurrently
		// updated by Emit() at the source
		c.Lock()
		wm, progressed := c.WatermarkGenerator.GenerateWatermark()
		if !progressed {
			c.Unlock()
			continue
		}

		// Broadcast the watermark to downstreams - already synchronized
		broadcastWatermarkExecutor(wm, false)

		c.Unlock()
	}
}

// Update max record timestamp for source with watermark generator added
func (c *CollectorBase[T]) updateMaxRecordTimestamp(record T) {

	// Get timestamp field of source output record
	timestamp := c.TimestampAssigner.GetTimestamp(record)

	// Update the max record timestamp if needed
	c.WatermarkGenerator.UpdateMaxRecordTimestamp(timestamp)
}

// Update the timestamp of a record
func (c *CollectorBase[T]) updateRecordTimestamp(record T) {

	// Check if the collector is source with watermark generator
	if c.WatermarkGenerator != nil {

		// if so, set the current timestamp to the record's timestamp field
		timestamp := c.TimestampAssigner.GetTimestamp(record)
		record.SetTimestamp(timestamp)
	} else {

		// Include two cases, both set the timestamp to c.CurrentTimestamp
		// 1. The collector is a source without watermark generator, set
		// timestamp to -1 (c.CurrentTimestamp is initialized to -1)
		// 2. The collector is a task, set timestamp to the current timestamp
		record.SetTimestamp(c.CurrentTimestamp)
	}
}

// Get downstream by worker id
func (c *CollectorBase[T]) getDownstreamByWorkerID(
	workerID uint16,
) *network.Downstream[T] {

	downstream, ok := c.Downstreams[workerID]

	// The requested downstream worker must be present in the collector
	if !ok {
		log.Fatalf("Downstream not found by worker id: %d\n", workerID)
	}

	return downstream
}
