package network_test

import (
	"fmt"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/internal/network"
	"github.com/CS-551/HoloStream/metric"
	"github.com/mus-format/mus-go/raw"
)

// Team 8: one channel with the load report (back channel), end to end: a real
// Downstream (sender) and Upstream (receiver) over a TCP connection on
// localhost. Checks that
//  1. every batch arrives, complete and in order, while the load reports flow
//     back on the same connection (the back channel does not disturb the data)
//  2. the reports reach the sender: RecvElapsedNs grows, and the idle time the
//     receiver reports is what the sender adds up in RecvIdleNs
//  3. termination is graceful: the sender's termination signal reaches the
//     receiver as a clean EOF (a TerminationSignal in its input buffer, no
//     error), both network routines end, and the reports stop
func TestLoadReportAndGracefulClose(t *testing.T) {
	type T = *tuple.Tuple2[int64, int64]
	var zero T
	typ := reflect.TypeOf(zero).Elem()
	encoder := network.CreateEncoder(typ)
	decoder := network.CreateDecoder(typ)
	sizer := network.CreateSizer(typ)

	const (
		numBatches   = 30
		recsPerBatch = 100
		sendGap      = 50 * time.Millisecond // ~1.5 s of sending: several reports (every 200 ms)
		idlePerBatch = 10 * time.Millisecond // idle the receiver "reports" per batch
	)

	config := configuration.Default()
	mcSend := metric.NewMetricCollector(time.Second, "", false, false, "sender:0")
	mcRecv := metric.NewMetricCollector(time.Second, "", false, false, "receiver:1")

	ln, err := net.Listen("tcp", "127.0.0.1:0") // free port: no clash with a running coordinator
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	// Receiver: accept, read the connection header (as the supplier does in
	// getConnectionNameAndType), start the upstream network routine
	accepted := make(chan *network.Upstream[T], 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			err = readConnHeader(conn)
		}
		if err != nil {
			acceptErr <- err
			return
		}
		accepted <- network.NewUpstream[T](conn, config, mcRecv)
	}()

	// Sender: the downstream network routine dials and sends the header
	ds := network.NewDownStream[T](ln.Addr().String(), config, mcSend, "sender")
	sendDone := make(chan struct{})
	go func() {
		ds.ConsumeOutputBuffer(encoder, false)
		close(sendDone)
	}()

	var up *network.Upstream[T]
	select {
	case up = <-accepted:
	case err := <-acceptErr:
		t.Fatalf("receiver setup: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("receiver: no connection within 5 s")
	}
	recvDone := make(chan struct{})
	go func() {
		up.SupplyInputBuffer(decoder, false) // returns only on a clean EOF
		close(recvDone)
	}()

	// Consumer of the receiver's input buffer: checks every record (in order,
	// content intact) and stops at the termination signal
	type result struct {
		records    int
		terminated bool
		err        error
	}
	consumed := make(chan result, 1)
	go func() {
		var r result
		next := int64(0)
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			wu, ok := up.ReadFromBufferNonblock()
			if !ok {
				time.Sleep(time.Millisecond)
				continue
			}
			switch wu.GetType() {
			case buffer.BatchWorkUnit:
				b := wu.(*buffer.Batch[T])
				for _, rec := range b.Records[:b.TotalNumRecords] {
					if rec.V1 != next || rec.V2 != 2*next {
						r.err = fmt.Errorf("record %d: got (%d, %d), want (%d, %d)",
							next, rec.V1, rec.V2, next, 2*next)
						consumed <- r
						return
					}
					next++
					r.records++
				}
			case buffer.TerminationSignalWorkUnit:
				r.terminated = true
				consumed <- r
				return
			}
		}
		r.err = fmt.Errorf("no termination signal within 20 s (%d records)", r.records)
		consumed <- r
	}()

	// 1. Send the batches; the receiver adds idle time as it goes
	seq := int64(0)
	for i := 0; i < numBatches; i++ {
		b := buffer.AllocateOutputBatch[T]()
		for j := 0; j < recsPerBatch; j++ {
			rec := &tuple.Tuple2[int64, int64]{V1: seq, V2: 2 * seq}
			b.AddRecord(rec, sizer(rec))
			seq++
		}
		ds.PushToBuffer(b)
		mcRecv.UpdateIdleTime(idlePerBatch)
		time.Sleep(sendGap)
	}
	time.Sleep(3 * 200 * time.Millisecond) // a few more reports after the last idle update

	// 2. The reports reached the sender
	elapsed := time.Duration(ds.RecvElapsedNs.Load())
	idle := time.Duration(ds.RecvIdleNs.Load())
	totalIdle := time.Duration(numBatches) * idlePerBatch
	t.Logf("sender got: receiver clock %v, receiver idle %v (receiver added %v in total)", elapsed, idle, totalIdle)
	if elapsed < time.Second {
		t.Errorf("receiver clock from the reports = %v, want >= 1 s (reports every 200 ms for ~2 s)", elapsed)
	}
	// The first report only sets the starting point, so the idle added
	// before it (~4 batches) is not counted; nothing may be counted twice
	if idle < totalIdle*7/10 || idle > totalIdle {
		t.Errorf("idle from the reports = %v, want between 70%% and 100%% of %v", idle, totalIdle)
	}
	if idle > elapsed {
		t.Errorf("idle %v > elapsed %v: impossible", idle, elapsed)
	}

	// 3. Graceful termination
	ds.PushToBuffer(buffer.NewTerminationSignal())

	r := <-consumed
	if r.err != nil {
		t.Fatalf("receiver: %v", r.err)
	}
	if r.records != numBatches*recsPerBatch {
		t.Errorf("receiver got %d records, want %d", r.records, numBatches*recsPerBatch)
	}
	if !r.terminated {
		t.Error("receiver: no termination signal in the input buffer")
	}
	waitClosed(t, sendDone, "sender routine (ConsumeOutputBuffer) did not end")
	waitClosed(t, recvDone, "receiver routine (SupplyInputBuffer) did not end on EOF")

	// The receiver's report goroutine stopped with its routine, so the
	// sender's totals no longer move
	before := ds.RecvElapsedNs.Load()
	time.Sleep(3 * 200 * time.Millisecond)
	if after := ds.RecvElapsedNs.Load(); after != before {
		t.Errorf("load reports still arriving after termination (%d -> %d)", before, after)
	}
	t.Logf("%d records in %d batches arrived in order; termination was a clean EOF and both routines ended",
		r.records, numBatches)
}

// Read the header every new connection starts with: the sender's operator
// name (8-byte length + string) and the connection type (1 byte)
func readConnHeader(conn net.Conn) error {
	buf := make([]byte, 8)
	if err := network.ReadAll(conn, buf, 8); err != nil {
		return fmt.Errorf("header length: %w", err)
	}
	n, _, err := raw.UnmarshalUint64(buf)
	if err != nil {
		return fmt.Errorf("header length: %w", err)
	}
	name := make([]byte, n)
	if err := network.ReadAll(conn, name, n); err != nil {
		return fmt.Errorf("header name: %w", err)
	}
	if err := network.ReadAll(conn, buf[:1], 1); err != nil {
		return fmt.Errorf("header type: %w", err)
	}
	return nil
}

func waitClosed(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Error(msg)
	}
}
