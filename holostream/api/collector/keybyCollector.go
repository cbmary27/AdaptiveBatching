package collector

import (
	"log"
	"reflect"
	"time"
	"unsafe"

	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	pb "github.com/CS-551/HoloStream/internal/grpc"
	"github.com/CS-551/HoloStream/internal/keyby"
	"github.com/CS-551/HoloStream/internal/network"
	"github.com/CS-551/HoloStream/internal/utils"
)

// T: output typle type
type KeybyCollector[T tuple.Tuple, K comparable] struct {
	*CollectorBase[T]

	// Map of pending batches for each downstream: workerId -> batch
	CurBatches map[uint16]*buffer.Batch[T]

	// Routing table for downstream
	RoutingTable *keyby.KeyLookupTable

	// key assigner
	KeyAssigner *ka.KeyAssigner[T, K]

	// Key encoder and size function
	keyEncoder network.EncodeFunc
	keySizer   network.SizeFunc
}

var _ Collector = (*KeybyCollector[tuple.Tuple, any])(nil)

// Constructor with keyby indexing called at compile time
func NewKeybyCollector[T tuple.Tuple, K comparable](
	keyAssigner *ka.KeyAssigner[T, K],
	operatorID string,
) *KeybyCollector[T, K] {

	collectorBase := NewCollectorBase[T](operatorID)

	var key K
	encoder := network.EncodeFuncFromKind(reflect.TypeOf(key).Kind())
	sizer := network.TupleSizeFuncFromKind(reflect.TypeOf(key).Kind())

	return &KeybyCollector[T, K]{
		CollectorBase: collectorBase,
		KeyAssigner:   keyAssigner,
		keyEncoder:    encoder,
		keySizer:      sizer,
	}
}

// Implement Collector interface - setup the collector
// During the runtime, establish the downstream network connections and
// allocate buffers based on coordinator task assignment request
func (c *KeybyCollector[T, K]) Setup(para *utils.OperatorSetupParas) {

	if para.KeybyCollectorRoutingTable == nil {
		log.Fatalln("KeybyCollector: keyby routing table is needed")
	}

	c.SetupCollectorBase(
		para.OperatorName,
		para.DownstreamInfoList,
		para.Config,
		para.MetricCollector,
	)

	// Allocate an empty CurBatches map
	curBatches := make(
		map[uint16]*buffer.Batch[T],
		len(para.DownstreamInfoList),
	)
	for _, downstreamInfo := range para.DownstreamInfoList {
		curBatches[uint16(downstreamInfo.WorkerId)] = buffer.AllocateOutputBatch[T]()
	}
	c.CurBatches = curBatches

	// Set the routing table for downstream
	c.RoutingTable = para.KeybyCollectorRoutingTable

	// Start the timer timeout routine if it's enabled
	if c.Config.EnablePendingBatchTimeout {
		// Team 8: the per-batch deadline routine only runs with the adaptive
		// timeout controller; otherwise the original flush-all timer
		if c.Config.EnableAdaptiveTimeoutController {
			go c.monitorExpiredTimeout(c.flushExpiredPendingBatches)
		} else {
			go c.monitorTimerTimeout(func() { c.flushAllPendingBatches(flushTimer) })
		}
	}

	// Start the watermark generator routine if it's enabled
	// This can only happen to source
	if c.WatermarkGenerator != nil {
		go c.startWatermarkGenerator(c.BroadcastWatermark)
	}

	// Team 8: batch size controller (off unless HOLO_CONTROLLER is set).
	// One pending batch per downstream; read under the lock because
	// UpdateRouting replaces CurBatches
	c.startThresholdController(func() int {
		c.Lock()
		defer c.Unlock()
		return len(c.CurBatches)
	})
	c.startBatchTargetController(func() int {
		c.Lock()
		defer c.Unlock()
		return len(c.CurBatches)
	}) // Team 8: batch target controller (HOLO_CONTROLLER=batchtarget)
	c.startBatchRateController(true) // Team 8: batch rate controller (HOLO_CONTROLLER=batchrate), one size per channel

	c.startTestChannelSizes() // Team 8: TEST ONLY (HOLO_CHANNEL_SIZES)

	// Team 8: busy controller (off unless HOLO_BUSY_CONTROLLER is set), one
	// size per channel
	c.startBusyController(true, para.WorkerID)
}

// Implement Collector interface - consume the resulting record
func (c *KeybyCollector[T, K]) Emit(t tuple.Tuple) {

	// Update the record timestamp
	c.updateRecordTimestamp(t.(T))

	// Serialize the key field of the output tuple for hash function
	key := c.KeyAssigner.GetKey(t.(T))
	ptrToKey := unsafe.Pointer(&key)
	serializedKey := make([]byte, c.keySizer(ptrToKey))
	c.keyEncoder(ptrToKey, serializedKey)

	// Emiting record is synchronized
	c.Lock()

	// // Team 8: read this collector's batch size once per record
	// batchSize := int(c.GetBatchSize())

	// Determine which downstream task to go based on key partition
	downstreamWorkerId := c.RoutingTable.KeyToWorkerID(serializedKey)
	downstream := c.getDownstreamByWorkerID(downstreamWorkerId)
	targetBatch := c.getPendingBatchByWorkerID(downstreamWorkerId)
	recordSize := c.GetSize(t)

	// Team 8: read this channel's batch size once per record
	batchSize := int(downstream.BatchSize.Load())

	// Team 8 addition
	// Check if current batch has sufficient space to hold the record
	if recordSize+int(targetBatch.TotalNumBytes) > batchSize {

		// Current batch is full and cannot hold the record
		// Flush the current batch first - push the batch into the output
		// buffer
		if targetBatch.TotalNumRecords > 0 {

			c.recordFlushSize(flushFull, targetBatch.TotalNumBytes, downstream.BatchSize.Load())
			downstream.SentBytes.Add(int64(targetBatch.TotalNumBytes)) // Team 8: per-channel rate

			// Flush current batch, push the batch into the output buffer
			downstream.PushToBuffer(targetBatch)

			// New batch to put current record
			c.CurBatches[downstreamWorkerId] = buffer.AllocateOutputBatch[T]()
		}

		// Only a recird bugger than what the network can carry is fatal
		if _, maxSize := c.batchSizeBounds(); recordSize > int(maxSize) {
			log.Fatalln("Record size exceeds max batch size - no support!")
		}
	}

	// Add the record to the current batch
	c.CurBatches[downstreamWorkerId].AddRecord(t.(T), recordSize)

	// If this is source with watermark generator added, update the max
	// record timestamp
	if c.WatermarkGenerator != nil {
		c.updateMaxRecordTimestamp(t.(T))
	}

	c.Unlock()
}

// Implement Collector interface - pause the emit()
func (c *KeybyCollector[T, K]) PauseEmit() {

	// Acquire the lock to block other accesses to Collector
	c.Lock()

	// Set the flag
	c.Paused = true

	// Flush all pending batches
	c.flushAllPendingBatches(flushOther)

	// Broadcast the drainingBarrier to all downstreams
	c.broadcastDrainBarrier()
}

// 1. Add/Remove downstream connections
// 2. Update routing for keyby collector
func (c *KeybyCollector[T, K]) UpdateRouting(
	downstreamsToAdd []*pb.DownstreamInfo,
	downstreamsToRemove []*pb.DownstreamInfo,
	newDownstreamKR *pb.SerializedKeyLookupTable,
) {

	if newDownstreamKR == nil {
		log.Fatalln("KeybyCollector: new KeyPartition is needed")
	}

	// Collector re-config is synchronized
	// In stop-and-restart protocol, pause is called before re-config, so lock
	// is already acquired by pause and we can safely apply the change. We only
	// need to acquire lock if it's not paused already - this is needed by
	// zero-downtime re-config protocol where pause is not needed.
	if !c.Paused {
		c.Lock()
	}

	// Flush the pending batches first to be safe
	c.flushAllPendingBatches(flushOther)

	// Connect to new downstreams
	c.connectToNewDownstreamsHelper(downstreamsToAdd)

	// Delete removed downstreams
	c.removeDownstreamsHelper(downstreamsToRemove)

	// Update routing table for updated key partition
	c.RoutingTable = keyby.DeserializeKeyLookupTable(
		newDownstreamKR.BucketRanges,
		c.Config,
	)

	// Rebuild the CurBatches map based on updated downstreams
	c.CurBatches = make(map[uint16]*buffer.Batch[T], len(c.Downstreams))
	for workerId := range c.Downstreams {
		c.CurBatches[workerId] = buffer.AllocateOutputBatch[T]()
	}

	if !c.Paused {
		c.Unlock()
	}
}

// Terminate downstream connections and clean up
func (c *KeybyCollector[T, K]) Terminate() {
	c.Lock()
	defer c.Unlock()

	// Flush all pending batches
	c.flushAllPendingBatches(flushOther)

	// Push termination signal to all downstream buffers
	c.terminate()
}

// Implement Collector interface - broadcast watermark
// Two cases to broadcast watermark:
// 1. Watermark generator at the source - this is already synchronized
// 2. Task main loop to broadcast a received watermark from upstream - need to
// handle sync here
func (c *KeybyCollector[T, K]) BroadcastWatermark(
	wm *buffer.Watermark,
	needSync bool,
) {

	if needSync {
		c.Lock()
	}

	// Flush all pending batches
	c.flushAllPendingBatches(flushWatermark)

	// Broadcast the watermark to all downstreams
	c.broadcastWatermarkHelper(wm)

	if needSync {
		c.Unlock()
	}
}

/******************************************************************************
					   Keyby collector specific utils
******************************************************************************/

// Flush all pending batches if any of them is not empty
// This is always executed in a synchronized manner
func (c *KeybyCollector[T, K]) flushAllPendingBatches(reason flushReason) {

	for workerId, batch := range c.CurBatches {

		// Flush the batch if it's not empty
		if batch.TotalNumRecords > 0 {

			// c.recordFlush(reason, batch.TotalNumBytes)
			c.recordFlushSize(reason, batch.TotalNumBytes, c.Downstreams[workerId].BatchSize.Load()) // Team 8: channel's size
			c.Downstreams[workerId].SentBytes.Add(int64(batch.TotalNumBytes)) // Team 8: per-channel rate

			// Flush the batch
			c.Downstreams[workerId].PushToBuffer(batch)

			// Init a new batch
			c.CurBatches[workerId] = buffer.AllocateOutputBatch[T]()
		}
	}
}

// Team 8: Added flushExpiredPendingBatches
// Checks the pending batch of each downstream channel separately
// Only overdue batches are flushed, batches that just started collecting are left alone.
// Returns the time left until the earliest
// remaining deadline and whether any non-empty batch is still pending.
// This is always executed in a synchronized manner
func (c *KeybyCollector[T, K]) flushExpiredPendingBatches(
	now time.Time,
) (time.Duration, bool) {

	var earliest time.Duration
	hasPending := false

	for workerId, batch := range c.CurBatches {

		if batch.TotalNumRecords == 0 {
			continue
		}

		remaining := remainingTimeout(
			batch.FirstRecordTime,
			now,
			c.timeoutFor(workerId),
		)

		if remaining <= 0 {
			// Overdue: flush and start a new batch
			c.recordFlushSize(flushTimer, batch.TotalNumBytes, c.Downstreams[workerId].BatchSize.Load()) // Team 8: fill stats
			c.Downstreams[workerId].SentBytes.Add(int64(batch.TotalNumBytes))                            // Team 8: per-channel rate (batchrate)
			c.Downstreams[workerId].PushToBuffer(batch)
			c.CurBatches[workerId] = buffer.AllocateOutputBatch[T]()
			continue
		}

		if !hasPending || remaining < earliest {
			earliest = remaining
		}
		hasPending = true
	}

	return earliest, hasPending
}

// Given worker id, get the target pending batch from CurBatches
func (c *KeybyCollector[T, K]) getPendingBatchByWorkerID(
	workerId uint16,
) *buffer.Batch[T] {

	targetBatch, ok := c.CurBatches[workerId]
	if !ok {
		log.Fatalf("CurBatches: worker id %d not found\n", workerId)
	}

	return targetBatch
}
