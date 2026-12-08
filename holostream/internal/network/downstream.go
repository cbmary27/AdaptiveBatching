package network

import (
	"log"
	"net"
	"sync/atomic"
	"time"

	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/metric"
	"github.com/mus-format/mus-go/ord"
	"github.com/mus-format/mus-go/raw"
)

type Downstream[T tuple.Tuple] struct {

	// Store the global config
	Config *configuration.Configuration

	// Copy of operator name this Downstream belongs to
	OperatorName string

	// Downstream address
	DownstreamAddr string

	// Output buffer
	OutputBuffer *buffer.RingBuffer[T]

	// Pointer to the MetricCollector. This is used to record the network
	// related metrics during runtime
	MetricCollector *metric.MetricCollector

	// Team 8: batch size of this channel
	BatchSize atomic.Int64

	// Team 8: bytes flushed into this channel so far (read by the batch
	// rate controller to get each channel's own input rate)
	SentBytes atomic.Int64

	// Team 8: the receiver's load, from its load reports. Running totals of
	// what changed between reports, so a controller can take its own
	// differences: busy = 1 - RecvIdleNs / RecvElapsedNs over its interval
	RecvIdleNs    atomic.Int64 // time the receiver task waited for input
	RecvElapsedNs atomic.Int64 // receiver clock time covered by the reports
}

// Initialize a downstream struct - including allocate output buffer
func NewDownStream[T tuple.Tuple](
	downstreamAddr string,
	config *configuration.Configuration,
	metricCollector *metric.MetricCollector,
	operatorName string,
) *Downstream[T] {

	if metricCollector == nil {
		log.Println("[info] No metric collector is configured")
	}

	//Team 8

	ds := &Downstream[T]{
		Config:          config,
		DownstreamAddr:  downstreamAddr,
		OutputBuffer:    buffer.NewOutputRingBuffer[T](config),
		MetricCollector: metricCollector,
		OperatorName:    operatorName,
	}
	ds.BatchSize.Store(config.BatchSize)

	// return &Downstream[T]{
	// 	Config:          config,
	// 	DownstreamAddr:  downstreamAddr,
	// 	OutputBuffer:    buffer.NewOutputRingBuffer[T](config),
	// 	MetricCollector: metricCollector,
	// 	OperatorName:    operatorName,
	// }

	return ds
}

// Network routine that consumes the output buffer
func (downstream *Downstream[T]) ConsumeOutputBuffer(
	encoder TupleEncoder,
	isPeerChannel bool,
) {

	// Establish the connection to downstream
	conn, err := net.Dial("tcp", downstream.DownstreamAddr)
	if err != nil {
		log.Fatalln(
			"Fail to establish tcp connection to " + downstream.DownstreamAddr,
		)
	}

	// First identify which upstream operator this connection belongs to
	// Each connection starts with the OperatorID as the first a few bytes:
	// | Length of OperatorID string (8 bytes) | OperatorID string | ... ...
	operatorIDLength := ord.SizeString(downstream.OperatorName, nil)
	buf := make([]byte, 8)
	raw.MarshalUint64(uint64(operatorIDLength), buf)
	WriteAll(conn, buf)

	buf = make([]byte, operatorIDLength)
	ord.MarshalString(downstream.OperatorName, nil, buf)
	WriteAll(conn, buf)

	// Identify the type of this connection: from peers or regular upstreams
	// 1 byte: 0 - regular upstream channel; 1 - peer channel
	buf = make([]byte, 1)
	if isPeerChannel {
		raw.MarshalUint8(1, buf)
		WriteAll(conn, buf)
	} else {
		raw.MarshalUint8(0, buf)
		WriteAll(conn, buf)
	}

	// Team 8 (comm off): commented out, not removed
	// // Team 8: back channel - read the receiver's reports for this link
	// go downstream.readCommReports(conn)

	// Team 8: read the receiver's load reports for this link
	go downstream.readLoadReports(conn)

	// TODO: formally define the tcp protocol and specify each feild. Now the
	// protocol bytes format is hard-coded as described below.
	// Pre-allocate network buffer byte[] limited by the configured batch size
	// The first 2 bytes are used to identify the type of the WorkUnit
	// If the WorkUnit is a *Batch[T]:
	//   The next 1-4 bytes are used to store size of the batch (# bytes)
	//   The next 5-8 bytes are used to store the number of records in the batch
	// 	 The next 9-17 bytes are used to store the time when the batch was
	// pushed
	//   to the network
	// So we need at most extra 18 bytes for the batch byte buffer

	//Team 8
	//The configuration right now
	//allows batch sizes of any size < Config.BatchSize to go through
	//So the limit should be the maximum batch size
	buf = make([]byte, downstream.Config.BatchSize+18)

	// Team 8: the network buffer never grows past the max batch size
	// (0 in configuration.Default(), e.g. in tests: fall back to BatchSize)
	maxBatchSize := downstream.Config.MaxBatchSize
	if maxBatchSize <= 0 {
		maxBatchSize = downstream.Config.BatchSize
	}
	maxBufSize := int(maxBatchSize) + 18

	var workUnit buffer.WorkUnit
	var ok bool
	var offset int
	sleepInterval := downstream.Config.BufferSleepInterval

	for {

		// Read a batch from buffer until success
		for {
			workUnit, ok = downstream.OutputBuffer.Dequeue()
			if ok {
				break
			}
			time.Sleep(sleepInterval)
		}

		// Based on the type of the WorkUnit, use different encoding schema
		switch value := workUnit.(type) {

		// This is a regular Batch element
		case *buffer.Batch[T]:

			// Team 8: grow the network buffer if this batch does not fit.
			// TotalNumBytes is the encoded size of the records, known before
			// encoding. The (possibly bigger) buffer is kept and reused for
			// the following batches
			if neededSize := 18 + int(value.TotalNumBytes); neededSize > len(buf) {
				oldSize := len(buf)
				buf, err = growBuffer(buf, neededSize, 0, maxBufSize)
				if err != nil {
					log.Fatalf("[Team-8] %s: %v", downstream.OperatorName, err)
				}
				// Team 8: log each time the send buffer grows
				log.Printf("[Team 8] %s -> %s: send buffer grew %d -> %d bytes (batch needs %d)",
					downstream.OperatorName, downstream.DownstreamAddr,
					oldSize, len(buf), neededSize)

				// Team 8: check the grown buffer fits the batch and stays
				// within the max
				if len(buf) < neededSize || len(buf) > maxBufSize {
					log.Fatalf("[Team 8] %s -> %s: send buffer size %d is wrong (batch needs %d, max %d)",
						downstream.OperatorName, downstream.DownstreamAddr,
						len(buf), neededSize, maxBufSize)
				}
			} else if logBatches {
				// Team 8: log the batch size when the send buffer is not changed
				log.Printf("[Team 8] %s -> %s: sent batch %d bytes, %d records (send buffer %d)",
					downstream.OperatorName, downstream.DownstreamAddr,
					value.TotalNumBytes, value.TotalNumRecords, len(buf))
			}

			// Record the time when the batch is consumed from the output buffer
			// This is used to calculate:
			// 1. OutputBufferQueueTime: time spent in the output buffer
			// 2. CommunicationTime: time spent in the network
			consumeTime := time.Now().UnixNano()

			// Update the OutputBufferQueueTime metric
			downstream.MetricCollector.UpdateOutputBufferQueueTime(time.Since(value.PushToOutputbufferTime).Nanoseconds())

			// Encode the type to 1 of uint16 (2 bytes)
			raw.MarshalUint16(uint16(buffer.BatchWorkUnit), buf)
			// Encode the batch size and record num into the next 8 bytes
			raw.MarshalUint32(uint32(value.TotalNumBytes), buf[2:])
			raw.MarshalUint32(uint32(value.TotalNumRecords), buf[6:])

			// Record the time the batch was pushed to the network in the next 8
			// bytes This is used to calculate the communication latency to
			// trasfer the batch to the downstream
			raw.MarshalInt64(consumeTime, buf[10:])

			// Encode the batch records - get the actual number of bytes encoded
			offset = 18
			for _, record := range value.Records {
				offset += encoder(record, buf[offset:])
			}

			// Team 8: check the whole batch was encoded into the buffer: the
			// encoded bytes must match the batch size written in the header,
			// since the receiver reads exactly that many bytes
			if offset != 18+int(value.TotalNumBytes) {
				log.Fatalf("[Team 8] %s -> %s: encoded %d bytes of batch data, header says %d",
					downstream.OperatorName, downstream.DownstreamAddr,
					offset-18, value.TotalNumBytes)
			}

		// This is a DrainBarrier element
		case *buffer.DrainBarrier:
			// Encode the type to 2 of uint16 (2 bytes)
			raw.MarshalUint16(uint16(buffer.DrainBarrierWorkUnit), buf)
			offset = 2

		// This is a Watermark element
		case *buffer.Watermark:
			// Encode the type to 3 of uint16 (2 bytes)
			raw.MarshalUint16(uint16(buffer.WatermarkWorkUnit), buf)
			// Encode the watermark timestamp into the next 8 bytes
			raw.MarshalInt64(value.Timestamp, buf[2:])
			offset = 10

		// This is a in-flight barrier
		case *buffer.InflightBarrier:
			// Encode the type to 4 of uint16 (2 bytes)
			raw.MarshalUint16(uint16(buffer.InflightBarrierWorkUnit), buf)
			offset = 2

		// This is a termination element - terminate the routine
		case *buffer.TerminationSignal:
			// Explicitly free the buffer
			downstream.OutputBuffer = nil
			// Close the tcp connection and exit the routine
			// Team 8 (comm off): commented out, not removed. Without the back
			// channel reader nothing closes the connection after a half close,
			// so the original full close is back
			// // Team 8: only the sending direction. The back channel reader
			// // keeps reading until the receiver closes, then closes the
			// // connection: a full close here could reset the receiver while
			// // it still reads (it would see an error instead of EOF)
			// if tcpConn, ok := conn.(*net.TCPConn); ok {
			// 	tcpConn.CloseWrite()
			// } else {
			// 	conn.Close()
			// }
			// conn.Close() // original HoloStream
			// Team 8: only the sending direction again: the load report reader
			// keeps reading until the receiver closes, then closes the
			// connection (a full close here could reset the receiver while it
			// still reads, so it would see an error instead of EOF)
			if tcpConn, ok := conn.(*net.TCPConn); ok {
				tcpConn.CloseWrite()
			} else {
				conn.Close()
			}
			return

		default:
			log.Fatalf("Unknown WorkUnit type: %v", value)
		}

		// Push the encoded byte[] to the network
		err = WriteAll(conn, buf[:offset])
		if err != nil {
			log.Fatalf("Error tcp sending: %v", err)
		}
	}
}

// Team 8 (comm off): commented out, not removed
// // Team 8: back channel, sending side. Reads the receiver's running totals of
// // this link's communication time and adds what changed since the previous
// // report to the MetricCollector. When the receiver closes (after our
// // termination signal or a scale-down), closes the connection and ends
// func (downstream *Downstream[T]) readCommReports(conn net.Conn) {
// 	buf := make([]byte, backChannelMsgSize)
// 	var prevNs, prevBatches int64
// 	for {
// 		if err := ReadAll(conn, buf, backChannelMsgSize); err != nil {
// 			conn.Close()
// 			return
// 		}
// 		commNs, _, _ := raw.UnmarshalInt64(buf)
// 		commBatches, _, _ := raw.UnmarshalInt64(buf[8:])
// 		if commBatches > prevBatches && downstream.MetricCollector != nil {
// 			downstream.MetricCollector.UpdateDownstreamComm(
// 				commNs-prevNs, commBatches-prevBatches)
// 		}
// 		prevNs, prevBatches = commNs, commBatches
// 	}
// }

// Team 8: load report, sending side. Reads the receiver's running idle total
// and clock, and adds what changed since the previous report to this channel
// (RecvIdleNs, RecvElapsedNs). When the receiver closes (after our termination
// signal or a scale-down), closes the connection and ends
func (downstream *Downstream[T]) readLoadReports(conn net.Conn) {
	buf := make([]byte, loadReportMsgSize)
	var prevIdle, prevClock int64
	first := true
	for {
		if err := ReadAll(conn, buf, loadReportMsgSize); err != nil {
			// Team 8: say why, so a closed connection can be traced (EOF =
			// the receiver closed its side, normal at the end of a job)
			log.Printf("[LOAD] %s -> %s: load report read ended (%v), closing the connection",
				downstream.OperatorName, downstream.DownstreamAddr, err)
			conn.Close()
			return
		}
		idle, _, _ := raw.UnmarshalInt64(buf)
		clock, _, _ := raw.UnmarshalInt64(buf[8:])
		// the first report only sets the starting point
		if !first && clock > prevClock {
			downstream.RecvIdleNs.Add(idle - prevIdle)
			downstream.RecvElapsedNs.Add(clock - prevClock)
		}
		prevIdle, prevClock, first = idle, clock, false
	}
}

// Push a batch into the buffer
func (downstream *Downstream[T]) PushToBuffer(workUnit buffer.WorkUnit) {

	sleepInterval := downstream.Config.BufferSleepInterval

	// Collect metrics for batch workUnit
	isBatch := workUnit.GetType() == buffer.BatchWorkUnit
	if isBatch {
		// Update the output rate
		downstream.MetricCollector.UpdateOutputRate(workUnit)

		// Team-8
		batch := workUnit.(*buffer.Batch[T])
		downstream.MetricCollector.UpdateBatchFill(batch.TotalNumRecords, batch.TotalNumBytes)
	}

	// Keep trying enqueue until success
	var ok bool
	for {

		// Update PushToOutputbufferTime for batch workUnit - used to calculate
		// output queue time. We need to update this at each iteration of the
		// loop to exclude blocking time if output buffer is full
		if isBatch {
			workUnit.(*buffer.Batch[T]).PushToOutputbufferTime = time.Now()
		}

		ok = downstream.OutputBuffer.Enqueue(workUnit)
		if ok {
			// Report 0 to ensure there is data point reported
			downstream.MetricCollector.UpdateBackpressureTime(0)
			break
		}
		//sleep till the output buffer has available slots
		time.Sleep(sleepInterval)

		// Update the BackpressureTime metric to capture this sleep time
		downstream.MetricCollector.UpdateBackpressureTime(sleepInterval)
	}
}
