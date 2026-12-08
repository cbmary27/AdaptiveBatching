package collector

import (
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/internal/network"
	"github.com/CS-551/HoloStream/metric"
)

// Team 8: Added tests for the collector flush path
// A fake sink replaces the network sender so every flushed batch can be inspected
// and each record carries an id plus a checksum derived from the id to detect loss
// duplication and corruption.
/******************************************************************************
	Test harness

	A collector normally hands batches to a Downstream whose network routine
	sends them over TCP. Here we build the Downstreams by hand and never start
	that routine. Instead a fake receiver goroutine reads each Downstream's
	OutputBuffer directly, so everything the collector flushes lands in memory
	where the test can check it.

	Every record is Tuple2[int,int]{V1: id, V2: checksum(id)}, so the receiver
	can detect missing, duplicated and corrupted records.
******************************************************************************/

type testTuple = *tuple.Tuple2[int, int]

// Team 8: Deterministic value derived from the record id
// The receiver recomputes it to detect corrupted records
func checksum(id int) int { return id*7919 + 13 }

func makeRecord(id int) testTuple { return tuple.NewTuple2(id, checksum(id)) }

type receivedBatch struct {
	downstream int
	at         time.Time
	records    []testTuple
	numRecords uint64
}

// Team 8: Fake sink. Reads the downstream output queue directly (no network thread) 
// and stores every received batch in memory for verification
type fakeSink struct {
	mu      sync.Mutex
	batches []receivedBatch
	done    sync.WaitGroup
}

func (s *fakeSink) consume(id int, ds *network.Downstream[testTuple]) {
	defer s.done.Done()
	for {
		wu, ok := ds.OutputBuffer.Dequeue()
		if !ok {
			time.Sleep(200 * time.Microsecond)
			continue
		}
		switch v := wu.(type) {
		case *buffer.Batch[testTuple]:
			recs := make([]testTuple, len(v.Records))
			copy(recs, v.Records)
			s.mu.Lock()
			s.batches = append(s.batches, receivedBatch{
				downstream: id,
				at:         time.Now(),
				records:    recs,
				numRecords: v.TotalNumRecords,
			})
			s.mu.Unlock()
		case *buffer.TerminationSignal:
			return
		}
	}
}

func (s *fakeSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.batches)
}

func (s *fakeSink) snapshot() []receivedBatch {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]receivedBatch, len(s.batches))
	copy(out, s.batches)
	return out
}

// Poll until at least n batches have arrived or the time is up
func (s *fakeSink) waitForBatches(n int, within time.Duration) bool {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if s.count() >= n {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return s.count() >= n
}

// Config for tests. recordsPerBatch decides the batch size in bytes.
func testConfig(recordsPerBatch int, timeout time.Duration) *configuration.Configuration {

	recSize := NewCollectorBase[testTuple]("size").GetSize(makeRecord(0))

	cfg := configuration.Default()
	cfg.BufferSize = 1000
	cfg.BufferSleepInterval = time.Millisecond
	cfg.BatchSize = int64(recordsPerBatch * recSize)
	cfg.EnablePendingBatchTimeout = true
	cfg.PendingBatchTimeoutInterval = timeout
	cfg.MinPendingBatchTimeout = 5 * time.Millisecond
	cfg.MaxPendingBatchTimeout = time.Hour
	return cfg
}

// Build a collector base wired to numDownstreams in-memory downstreams, with a
// fake receiver on each.
func newTestBase(
	t *testing.T,
	cfg *configuration.Configuration,
	numDownstreams int,
) (*CollectorBase[testTuple], *fakeSink) {

	mc := metric.NewMetricCollector(time.Second, "", false, false, "test")

	base := NewCollectorBase[testTuple]("test-op")
	base.Config = cfg
	base.MetricCollector = mc
	base.PendingBatchTimeout = cfg.PendingBatchTimeoutInterval
	base.batchSize.Store(cfg.BatchSize) // Team 8: runtime batch size starts at the config value (as in Setup)
	base.Downstreams = make(map[uint16]*network.Downstream[testTuple])

	sink := &fakeSink{}
	for i := 0; i < numDownstreams; i++ {
		ds := &network.Downstream[testTuple]{
			Config:          cfg,
			OperatorName:    "test-op",
			OutputBuffer:    buffer.NewOutputRingBuffer[testTuple](cfg),
			MetricCollector: mc,
		}
		ds.BatchSize.Store(cfg.BatchSize) // Team 8: per-channel batch size (keyBy)
		base.Downstreams[uint16(i)] = ds
		sink.done.Add(1)
		go sink.consume(i, ds)
	}

	// Stop the fake receivers when the test ends
	t.Cleanup(func() {
		for _, ds := range base.Downstreams {
			ds.PushToBuffer(buffer.NewTerminationSignal())
		}
		sink.done.Wait()
	})

	return base, sink
}

func newTestRoundRobin(
	t *testing.T,
	cfg *configuration.Configuration,
	numDownstreams int,
	startTimeoutLoop bool,
) (*RoundRobinCollector[testTuple], *fakeSink) {

	base, sink := newTestBase(t, cfg, numDownstreams)

	c := &RoundRobinCollector[testTuple]{
		CollectorBase:     base,
		CurBatch:          buffer.AllocateOutputBatch[testTuple](),
		NextDownstreamIdx: -1,
	}
	for i := 0; i < numDownstreams; i++ {
		c.DownstreamList = append(c.DownstreamList, uint16(i))
	}

	if startTimeoutLoop {
		go c.monitorExpiredTimeout(c.flushExpiredPendingBatch)
	}
	return c, sink
}

// Team 8: Checks that every record arrived exactly once and unchanged
// The core check: every id in [0, sent) arrived exactly once and unchanged,
// batch headers match their contents, and each downstream saw ids in order.
func verifyExactlyOnce(t *testing.T, sink *fakeSink, sent int) {
	t.Helper()

	seen := make(map[int]int, sent)
	lastID := make(map[int]int)
	problems := 0
	report := func(format string, args ...any) {
		problems++
		if problems <= 8 {
			t.Errorf(format, args...)
		}
	}

	for bi, b := range sink.snapshot() {
		if uint64(len(b.records)) != b.numRecords {
			report("batch %d: header says %d records, contains %d",
				bi, b.numRecords, len(b.records))
		}
		if len(b.records) == 0 {
			report("batch %d: empty batch was sent", bi)
		}
		for _, r := range b.records {
			if r.V2 != checksum(r.V1) {
				report("corrupted record: id %d has checksum %d, want %d",
					r.V1, r.V2, checksum(r.V1))
			}
			seen[r.V1]++

			if last, ok := lastID[b.downstream]; ok && r.V1 <= last {
				report("downstream %d: id %d arrived after id %d (reordered)",
					b.downstream, r.V1, last)
			}
			lastID[b.downstream] = r.V1
		}
	}

	for id := 0; id < sent; id++ {
		switch n := seen[id]; {
		case n == 0:
			report("record %d never arrived (lost)", id)
		case n > 1:
			report("record %d arrived %d times (duplicated)", id, n)
		}
	}
	for id := range seen {
		if id < 0 || id >= sent {
			report("received unknown record id %d", id)
		}
	}
	if problems > 8 {
		t.Errorf("... and %d more problems", problems-8)
	}
}

/******************************************************************************
	Exactly-once
******************************************************************************/

// Size-triggered flushes plus the final flush at Terminate: nothing lost,
// duplicated or corrupted, across several downstreams.
func TestExactlyOnce_SizeFlushAndTerminate(t *testing.T) {

	const total = 1005 // not a multiple of the batch capacity on purpose

	cfg := testConfig(10, time.Hour) // timeout never fires here
	c, sink := newTestRoundRobin(t, cfg, 3, false)

	for i := 0; i < total; i++ {
		c.Emit(makeRecord(i))
	}
	c.Terminate()
	sink.done.Wait()

	verifyExactlyOnce(t, sink, total)
}

// Records keep flowing while another goroutine changes the timeout at random.
// Run with -race. The seed is logged; set HOLO_TEST_SEED to replay a failure.
func TestExactlyOnce_WhileTimeoutChanging(t *testing.T) {

	const total = 20000

	seed := time.Now().UnixNano()
	if s := os.Getenv("HOLO_TEST_SEED"); s != "" {
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			seed = v
		}
	}
	t.Logf("seed = %d (set HOLO_TEST_SEED=%d to replay)", seed, seed)
	rng := rand.New(rand.NewSource(seed))

	cfg := testConfig(50, 20*time.Millisecond)
	c, sink := newTestRoundRobin(t, cfg, 2, true)

	stop := make(chan struct{})
	changerDone := make(chan struct{})
	go func() {
		defer close(changerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			d := time.Duration(5+rng.Intn(46)) * time.Millisecond // 5..50ms
			if err := c.SetPendingBatchTimeout(d); err != nil {
				t.Errorf("valid timeout %v rejected: %v", d, err)
				return
			}
			time.Sleep(time.Duration(1+rng.Intn(3)) * time.Millisecond)
		}
	}()

	for i := 0; i < total; i++ {
		c.Emit(makeRecord(i))
		if i%100 == 0 {
			time.Sleep(time.Millisecond) // let timeouts fire mid-stream
		}
	}

	close(stop)
	<-changerDone
	c.Terminate()
	sink.done.Wait()

	verifyExactlyOnce(t, sink, total)
}

/******************************************************************************
	Timeout behavior (real clock; bounds are deliberately generous)
******************************************************************************/

// A half-full batch is flushed once its timeout has passed - not before.
func TestTimeout_FlushesPartialBatch(t *testing.T) {

	const timeout = 100 * time.Millisecond

	cfg := testConfig(1000, timeout)
	c, sink := newTestRoundRobin(t, cfg, 1, true)

	t0 := time.Now()
	for i := 0; i < 3; i++ {
		c.Emit(makeRecord(i))
	}

	if !sink.waitForBatches(1, time.Second) {
		t.Fatal("pending batch was never flushed by the timeout")
	}

	b := sink.snapshot()[0]
	elapsed := b.at.Sub(t0)
	if elapsed < timeout {
		t.Errorf("flushed after %v, before the %v timeout", elapsed, timeout)
	}
	if elapsed > timeout+300*time.Millisecond {
		t.Errorf("flushed after %v, far later than the %v timeout", elapsed, timeout)
	}
	if len(b.records) != 3 {
		t.Errorf("flushed batch has %d records, want 3", len(b.records))
	}
	verifyExactlyOnce(t, sink, 3)
}

// The deadline starts at the batch's FIRST record: a record added later does
// not restart the clock, and does not get a batch of its own.
func TestTimeout_MeasuredFromFirstRecord(t *testing.T) {

	const timeout = 300 * time.Millisecond

	cfg := testConfig(1000, timeout)
	c, sink := newTestRoundRobin(t, cfg, 1, true)

	t0 := time.Now()
	c.Emit(makeRecord(0))
	time.Sleep(50 * time.Millisecond)
	c.Emit(makeRecord(1))

	if !sink.waitForBatches(1, 2*time.Second) {
		t.Fatal("pending batch was never flushed by the timeout")
	}
	time.Sleep(100 * time.Millisecond) // a wrongly separate 2nd batch would show

	batches := sink.snapshot()
	if len(batches) != 1 || len(batches[0].records) != 2 {
		t.Fatalf("want exactly 1 batch of 2 records, got %d batch(es)", len(batches))
	}
	if elapsed := batches[0].at.Sub(t0); elapsed < timeout {
		t.Errorf("flushed after %v, before the %v timeout", elapsed, timeout)
	}
	verifyExactlyOnce(t, sink, 2)
}

// Shrinking the timeout below a pending batch's age flushes it right away
// (within one wake-up), with all its records.
func TestTimeout_ShrinkFlushesOverdueBatch(t *testing.T) {

	cfg := testConfig(1000, time.Hour)
	c, sink := newTestRoundRobin(t, cfg, 1, true)

	c.Emit(makeRecord(0))
	time.Sleep(50 * time.Millisecond)
	if n := sink.count(); n != 0 {
		t.Fatalf("batch flushed early (%d batches) under a 1h timeout", n)
	}

	changedAt := time.Now()
	if err := c.SetPendingBatchTimeout(20 * time.Millisecond); err != nil {
		t.Fatalf("SetPendingBatchTimeout: %v", err)
	}

	if !sink.waitForBatches(1, 500*time.Millisecond) {
		t.Fatal("overdue batch was not flushed after the timeout shrank")
	}
	b := sink.snapshot()[0]
	if b.at.Before(changedAt) {
		t.Error("batch arrived before the timeout was changed")
	}
	verifyExactlyOnce(t, sink, 1)
}

// Growing the timeout gives a pending batch more time: its deadline moves to
// first record + new timeout.
func TestTimeout_GrowDelaysFlush(t *testing.T) {

	cfg := testConfig(1000, 100*time.Millisecond)
	c, sink := newTestRoundRobin(t, cfg, 1, true)

	t0 := time.Now()
	c.Emit(makeRecord(0))
	time.Sleep(40 * time.Millisecond)
	if err := c.SetPendingBatchTimeout(400 * time.Millisecond); err != nil {
		t.Fatalf("SetPendingBatchTimeout: %v", err)
	}

	// Well past the old 100ms deadline, still before the new 400ms one
	time.Sleep(time.Until(t0.Add(300 * time.Millisecond)))
	if n := sink.count(); n != 0 {
		t.Fatalf("batch flushed at ~300ms although the timeout was raised to 400ms")
	}

	if !sink.waitForBatches(1, time.Second) {
		t.Fatal("batch never flushed after the raised timeout")
	}
	if elapsed := sink.snapshot()[0].at.Sub(t0); elapsed < 400*time.Millisecond {
		t.Errorf("flushed after %v, before the raised 400ms timeout", elapsed)
	}
	verifyExactlyOnce(t, sink, 1)
}

func TestSetPendingBatchTimeout_Validation(t *testing.T) {

	cfg := testConfig(10, 50*time.Millisecond)
	cfg.MinPendingBatchTimeout = 10 * time.Millisecond
	cfg.MaxPendingBatchTimeout = time.Second
	c, _ := newTestRoundRobin(t, cfg, 1, false)

	current := func() time.Duration {
		c.Lock()
		defer c.Unlock()
		return c.PendingBatchTimeout
	}

	for _, bad := range []time.Duration{0, -time.Millisecond, time.Millisecond, 2 * time.Second} {
		if err := c.SetPendingBatchTimeout(bad); err == nil {
			t.Errorf("timeout %v was accepted, want an error", bad)
		}
		if got := current(); got != 50*time.Millisecond {
			t.Errorf("rejected timeout %v changed the setting to %v", bad, got)
		}
	}

	if err := c.SetPendingBatchTimeout(200 * time.Millisecond); err != nil {
		t.Fatalf("valid timeout rejected: %v", err)
	}
	if got := current(); got != 200*time.Millisecond {
		t.Errorf("timeout = %v, want 200ms", got)
	}
}

/******************************************************************************
	Deadline logic with a controlled clock (no sleeping, no timeout loop)
******************************************************************************/

func TestFlushExpired_RoundRobin(t *testing.T) {

	const timeout = 100 * time.Millisecond
	base := time.Now()

	tests := []struct {
		name          string
		age           time.Duration
		wantFlushed   bool
		wantRemaining time.Duration
	}{
		{"fresh", 0, false, 100 * time.Millisecond},
		{"midway", 40 * time.Millisecond, false, 60 * time.Millisecond},
		{"exactly due", 100 * time.Millisecond, true, 0},
		{"overdue", 250 * time.Millisecond, true, 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, sink := newTestRoundRobin(t, testConfig(1000, timeout), 1, false)

			c.Emit(makeRecord(0))
			c.CurBatch.FirstRecordTime = base

			remaining, hasPending := c.flushExpiredPendingBatch(base.Add(tc.age))

			if tc.wantFlushed {
				if hasPending || remaining != 0 {
					t.Errorf("got (%v, %v), want (0, false)", remaining, hasPending)
				}
				if c.CurBatch.TotalNumRecords != 0 {
					t.Error("batch is still pending after being flushed")
				}
				if !sink.waitForBatches(1, time.Second) {
					t.Fatal("flushed batch never reached the receiver")
				}
				verifyExactlyOnce(t, sink, 1)
			} else {
				if !hasPending || remaining != tc.wantRemaining {
					t.Errorf("got (%v, %v), want (%v, true)",
						remaining, hasPending, tc.wantRemaining)
				}
				if c.CurBatch.TotalNumRecords != 1 {
					t.Error("batch was flushed before its deadline")
				}
				if n := sink.count(); n != 0 {
					t.Errorf("%d batch(es) reached the receiver, want 0", n)
				}
			}
		})
	}

	t.Run("empty batch", func(t *testing.T) {
		c, sink := newTestRoundRobin(t, testConfig(1000, timeout), 1, false)
		remaining, hasPending := c.flushExpiredPendingBatch(base)
		if hasPending || remaining != 0 || sink.count() != 0 {
			t.Errorf("empty batch: got (%v, %v), %d flushed",
				remaining, hasPending, sink.count())
		}
	})
}

// Keyby: each downstream's batch has its own deadline. Only the overdue one is
// flushed; the other is left alone and reported as the next deadline.
func TestFlushExpired_Keyby_OnlyOverdueBatches(t *testing.T) {

	const timeout = 100 * time.Millisecond
	base := time.Now()

	cfg := testConfig(1000, timeout)
	cb, sink := newTestBase(t, cfg, 2)
	c := &KeybyCollector[testTuple, int]{
		CollectorBase: cb,
		CurBatches: map[uint16]*buffer.Batch[testTuple]{
			0: buffer.AllocateOutputBatch[testTuple](),
			1: buffer.AllocateOutputBatch[testTuple](),
		},
	}

	size := cb.GetSize(makeRecord(0))
	c.CurBatches[0].AddRecord(makeRecord(0), size)
	c.CurBatches[0].FirstRecordTime = base
	c.CurBatches[1].AddRecord(makeRecord(1), size)
	c.CurBatches[1].FirstRecordTime = base.Add(60 * time.Millisecond)

	// At base+100ms: batch 0 is due, batch 1 is only 40ms old
	remaining, hasPending := c.flushExpiredPendingBatches(base.Add(timeout))
	if !hasPending || remaining != 60*time.Millisecond {
		t.Errorf("got (%v, %v), want (60ms, true)", remaining, hasPending)
	}
	if c.CurBatches[0].TotalNumRecords != 0 {
		t.Error("overdue batch 0 was not flushed")
	}
	if c.CurBatches[1].TotalNumRecords != 1 {
		t.Error("batch 1 was flushed before its own deadline")
	}
	if !sink.waitForBatches(1, time.Second) {
		t.Fatal("flushed batch never reached the receiver")
	}
	if got := sink.snapshot()[0].downstream; got != 0 {
		t.Errorf("flushed batch went to downstream %d, want 0", got)
	}

	// At base+160ms: batch 1 is now due as well
	remaining, hasPending = c.flushExpiredPendingBatches(base.Add(160 * time.Millisecond))
	if hasPending || remaining != 0 {
		t.Errorf("got (%v, %v), want (0, false)", remaining, hasPending)
	}
	if !sink.waitForBatches(2, time.Second) {
		t.Fatal("second batch never reached the receiver")
	}
	verifyExactlyOnce(t, sink, 2)
}
