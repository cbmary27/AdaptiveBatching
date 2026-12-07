package network

import (
	"io"
	"log"
	"net"
	// "sync/atomic" // Team 8 (comm off): only used by linkCommNs / linkCommBatches
	"time"

	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/metric"
	"github.com/mus-format/mus-go/raw"
)

type Upstream[T tuple.Tuple] struct {

	// Store the global config
	Config *configuration.Configuration

	// Established connection from the upstream
	Connection net.Conn

	// Input buffer
	InputBuffer *buffer.RingBuffer[T]

	// Current watermark of this upstream
	WM *buffer.Watermark

	// Pointer to the MetricCollector. This is used to record the network
	// related metrics during runtime
	MetricCollector *metric.MetricCollector

	// Team 8 (comm off): commented out, not removed
	// // Team 8: running totals of the communication time on this link only,
	// // reported back to the sender (back channel)
	// linkCommNs      atomic.Int64
	// linkCommBatches atomic.Int64
}

// Team 8 (comm off): commented out, not removed
// // Team 8: back channel. The receiver sends its communication time for a link
// // back on the same TCP connection, so the sender (which sets the batch size
// // of that link) sees the congestion before its own output buffer fills.
// // Message: running totals commNs (int64) and commBatches (int64)
// const (
// 	backChannelInterval = 200 * time.Millisecond
// 	backChannelMsgSize  = 16
// )

// Team 8: load report (back channel). Every loadReportInterval the receiver
// sends its running idle time and its own clock (both int64, ns) back on the
// same TCP connection, so the sender (which sets the batch size of this link)
// can compute the receiver's busy share = 1 - idle share
const (
	loadReportInterval = 200 * time.Millisecond
	loadReportMsgSize  = 16
)

// Team 8: clock for the load report. Monotonic; only differences on the
// receiver's own clock are used, so clock offsets between nodes do not matter
var loadClockStart = time.Now()

// Initialize an upstream struct - including allocate input buffer
func NewUpstream[T tuple.Tuple](
	conn net.Conn,
	config *configuration.Configuration,
	metricCollector *metric.MetricCollector,
) *Upstream[T] {

	if metricCollector == nil {
		log.Fatalln("[info] No metric collector is configured")
	}

	return &Upstream[T]{
		Config:          config,
		Connection:      conn,
		InputBuffer:     buffer.NewInputRingBuffer[T](config),
		WM:              buffer.NewWatermark(-1),
		MetricCollector: metricCollector,
	}
}

// Network routine that reads from connection and supplies input buffer
func (upstream *Upstream[T]) SupplyInputBuffer(
	decoder TupleDecoder,
	isPeer bool,
) {

	// Pre-allocate network buffer byte[] limited by the configured batch size
	// The first 2 bytes are used to identify the type of the WorkUnit
	// If the WorkUnit is a *Batch[T]:
	//   The next 1-4 bytes are used to store size of the batch (# bytes)
	//   The next 5-8 bytes are used to store the number of records in the batch
	// The next 9-16 bytes are used to store the time when the batch was pushed
	//   to the network
	// So we need at most extra 18 bytes for the batch byte buffer
	buf := make([]byte, upstream.Config.BatchSize+18)

	// Team-8: the network buffer never grows past the max batch size
	// (0 in configuration.Default(), e.g. in tests: fall back to BatchSize).
	// This also rejects a corrupt header claiming a huge batch size
	maxBatchSize := upstream.Config.MaxBatchSize
	if maxBatchSize <= 0 {
		maxBatchSize = upstream.Config.BatchSize
	}
	maxBufSize := int(maxBatchSize) + 18

	var ok bool
	var offset int
	var err error
	sleepInterval := upstream.Config.BufferSleepInterval

	// Team 8 (comm off): commented out, not removed
	// // Team 8: report this link's communication time to the sender. Its own
	// // goroutine, so it keeps reporting while this loop is blocked on a full
	// // input buffer (exactly when the report matters). Stops with this routine
	// done := make(chan struct{})
	// defer close(done)
	// go upstream.reportCommToSender(done)

	// Team 8: report this task's idle time to the sender of this link. Its own
	// goroutine, so it keeps reporting while this loop is blocked on a full
	// input buffer. Stops with this routine
	loadDone := make(chan struct{})
	defer close(loadDone)
	go upstream.reportLoadToSender(loadDone)

	for {

		// Read a WorkUnit raw data from the network
		var workUnit buffer.WorkUnit

		// Read WorkUnit type
		err = ReadAll(upstream.Connection, buf, 2)
		if err != nil {

			// Handle connection close during runtime. Distinguish between:
			// 1. PeerCollector is deactivated after reconfiguration
			// 2. An upstream is removed during scale-down
			if err == io.EOF {

				// Push the termination signal into the input buffer
				workUnit := buffer.NewTerminationSignal()
				if isPeer {
					workUnit.SetPeer()
				}
				for {
					ok = upstream.InputBuffer.Enqueue(workUnit)
					if ok {
						break
					}
					time.Sleep(sleepInterval)
				}
				// Team 8: close our side too, so the sender's back channel
				// reader sees EOF and closes the connection completely
				upstream.Connection.Close()
				// Gracefully exit the network routine
				return

			} else {
				log.Fatalf("Error tcp reading: %v", err)
			}
		}
		workUnitType, _, err := raw.UnmarshalUint16(buf)
		if err != nil {
			log.Fatalf("Error decoding WorkUnit type: %v", err)
		}

		// Do further decoding based on the WorkUnit type
		var networkPushTime int64
		switch buffer.WorkUnitType(workUnitType) {

		// This is a regular Batch WorkUnit
		case buffer.BatchWorkUnit:
			// Read batch metadata - batch size
			err = ReadAll(upstream.Connection, buf[2:], 4)
			if err != nil {
				log.Fatalf("Error tcp reading: %v", err)
			}
			batchSize, _, err := raw.UnmarshalUint32(buf[2:])
			if err != nil {
				log.Fatalf("Error decoding batch metadata: %v", err)
			}

			// Read batch metadata - num records
			err = ReadAll(upstream.Connection, buf[6:], 4)
			if err != nil {
				log.Fatalf("Error tcp reading: %v", err)
			}
			numRecords, _, err := raw.UnmarshalUint32(buf[6:])
			if err != nil {
				log.Fatalf("Error decoding batch metadata: %v", err)
			}

			// Read batch metadata - time when the batch enters the network
			// stack in the upstream operator
			err = ReadAll(upstream.Connection, buf[10:], 8)
			if err != nil {
				log.Fatalf("Error tcp reading: %v", err)
			}
			networkPushTime, _, err = raw.UnmarshalInt64(buf[10:])
			if err != nil {
				log.Fatalf("Error decoding batch metadata: %v", err)
			}

			// Team-8: grow the network buffer if this batch does not fit. The
			// batch size is known from the header read above. The 18 header
			// bytes are copied into the new buffer, and the (possibly bigger)
			// buffer is kept and reused for the following batches
			if neededSize := 18 + int(batchSize); neededSize > len(buf) {
				oldSize := len(buf)
				buf, err = growBuffer(buf, neededSize, 18, maxBufSize)
				if err != nil {
					log.Fatalf("[Team-8] upstream: %v", err)
				}
				// Team 8: log each time the receive buffer grows
				log.Printf("[Team 8] from %s: receive buffer grew %d -> %d bytes (batch needs %d)",
					upstream.Connection.RemoteAddr(), oldSize, len(buf), neededSize)

				// Team 8: check the grown buffer fits the batch and stays
				// within the max
				if len(buf) < neededSize || len(buf) > maxBufSize {
					log.Fatalf("[Team 8] from %s: receive buffer size %d is wrong (batch needs %d, max %d)",
						upstream.Connection.RemoteAddr(), len(buf), neededSize, maxBufSize)
				}

				// Team 8: check the 18 header bytes were copied into the new
				// buffer (decode them again and compare)
				newBatchSize, _, _ := raw.UnmarshalUint32(buf[2:])
				newNumRecords, _, _ := raw.UnmarshalUint32(buf[6:])
				if newBatchSize != batchSize || newNumRecords != numRecords {
					log.Fatalf("[Team 8] from %s: header changed after grow (size %d -> %d, records %d -> %d)",
						upstream.Connection.RemoteAddr(),
						batchSize, newBatchSize, numRecords, newNumRecords)
				}
			} else if logBatches {
				// Team 8: log the batch size when the receive buffer is not changed
				log.Printf("[Team 8] from %s: received batch %d bytes, %d records (receive buffer %d)",
					upstream.Connection.RemoteAddr(), batchSize, numRecords, len(buf))
			}

			// Read actual batch data
			err = ReadAll(upstream.Connection, buf[18:], uint64(batchSize))
			if err != nil {
				log.Fatalf("Error tcp reading: %v", err)
			}

			// Decode a batch
			// Request a pre-allocated batch to receive the decoded records
			receiverBatch := upstream.InputBuffer.GetFromBatchPool()
			if uint64(numRecords) > receiverBatch.Capacity {
				// The pre-allocated batch doesn't have enough record slots ->
				// expand it
				receiverBatch.ExpandBatchCapacity(
					uint64(numRecords) - receiverBatch.Capacity,
				)
			}

			// Decode data from buffer to pre-allocated batch
			offset = 18
			var n int
			for i := uint32(0); i < numRecords; i++ {
				n, err = decoder(receiverBatch.Records[i], buf[offset:])
				if err != nil {
					log.Fatalf("Error decoding batch data: %v", err)
				}
				offset += n
			}

			// Team 8: check the decoder used exactly the batch data that was
			// read: fewer or more bytes means the batch was cut off or corrupt
			if offset != 18+int(batchSize) {
				log.Fatalf("[Team 8] from %s: decoded %d bytes of batch data, header says %d",
					upstream.Connection.RemoteAddr(), offset-18, batchSize)
			}
			// Reset batch metadata
			receiverBatch.TotalNumBytes = uint64(batchSize)
			receiverBatch.TotalNumRecords = uint64(numRecords)

			if upstream.Config.DebugMode {
				log.Printf(
					"Received a batch [size: %d, num records: %d]\n",
					batchSize,
					numRecords,
				)
			}

			// Cast the batch to an interface
			workUnit = receiverBatch

			// Time the batch is deserialized and ready for the input buffer
			networkConsumeTime := time.Now()
			// Update communication latency
			upstream.MetricCollector.UpdateCommunicationLatency(
				networkConsumeTime.UnixNano() - networkPushTime,
			)
			// Team 8 (comm off): commented out, not removed
			// // Team 8: also per link, for the back channel
			// upstream.linkCommNs.Add(networkConsumeTime.UnixNano() - networkPushTime)
			// upstream.linkCommBatches.Add(1)

			// Update the time when the batch was pushed to the input buffer
			// This includes blocking time if input buffer is full
			receiverBatch.InputBufferInsertTime = networkConsumeTime

		// This is a DrainBarrier WorkUnit
		case buffer.DrainBarrierWorkUnit:
			workUnit = buffer.NewDrainBarrier()

		// This is a Watermark WorkUnit
		case buffer.WatermarkWorkUnit:
			// Read watermark timestamp
			err = ReadAll(upstream.Connection, buf[2:], 8)
			if err != nil {
				log.Fatalf("Error tcp reading: %v", err)
			}
			timestamp, _, err := raw.UnmarshalInt64(buf[2:])
			if err != nil {
				log.Fatalf("Error decoding batch metadata: %v", err)
			}
			workUnit = buffer.NewWatermark(timestamp)

		default:
			log.Fatalf("Unsupported WorkUnit type: %d", workUnitType)
		}

		// Push the batch to the input buffer
		for {
			ok = upstream.InputBuffer.Enqueue(workUnit)
			if ok {
				break
			}
			time.Sleep(sleepInterval)
		}
	}
}

// Team 8 (comm off): commented out, not removed
// // Team 8: back channel, receiving side. Every backChannelInterval, write this
// // link's running communication time totals to the sender. Ends when done is
// // closed or the write fails (the sender closed the connection)
// func (upstream *Upstream[T]) reportCommToSender(done <-chan struct{}) {
// 	buf := make([]byte, backChannelMsgSize)
// 	ticker := time.NewTicker(backChannelInterval)
// 	defer ticker.Stop()
// 	for {
// 		select {
// 		case <-done:
// 			return
// 		case <-ticker.C:
// 		}
// 		raw.MarshalInt64(upstream.linkCommNs.Load(), buf)
// 		raw.MarshalInt64(upstream.linkCommBatches.Load(), buf[8:])
// 		if err := WriteAll(upstream.Connection, buf); err != nil {
// 			return
// 		}
// 	}
// }

// Team 8: load report, receiving side. Every loadReportInterval, write this
// task's running idle total and the receiver's clock to the sender. Ends when
// done is closed or the write fails (the sender closed the connection)
func (upstream *Upstream[T]) reportLoadToSender(done <-chan struct{}) {
	buf := make([]byte, loadReportMsgSize)
	ticker := time.NewTicker(loadReportInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
		}
		raw.MarshalInt64(upstream.MetricCollector.IdleTotalNs(), buf)
		raw.MarshalInt64(time.Since(loadClockStart).Nanoseconds(), buf[8:])
		if err := WriteAll(upstream.Connection, buf); err != nil {
			return
		}
	}
}

// Try to read a batch from the buffer - this is unblocking operation
func (upstream *Upstream[T]) ReadFromBufferNonblock() (buffer.WorkUnit, bool) {

	// Try to read a WorkUnit from the buffer. If fail (buffer empty), return
	// false
	workUnit, ok := upstream.InputBuffer.Dequeue()
	if ok {
		return workUnit, true
	}
	return nil, false
}
