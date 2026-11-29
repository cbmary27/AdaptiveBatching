package runtimeBatchSizeTest

import (
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/internal/constants"
	"github.com/CS-551/HoloStream/state/stateBackend"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
	"github.com/CS-551/HoloStream/worker"
	"github.com/mus-format/mus-go/varint"
)

// Team 8: end-to-end test for changing the batch size at runtime.
// Based on test/statefulMapTest/counter_test.go, with parallelism 1
// (Team 8: the mapper can have more, see HOLO_MAPPER_PARALLELISM):
//   source -(KeyBy)-> statefulMapper (counter) -(round robin)-> sink
//
// The batch size starts small (1024 bytes) and the test-only schedule in the
// collector (HOLO_BATCH_SCHEDULE) changes it while records are flowing:
// 4096 -> 65536 -> 32768. 65536 is far above the start, so the network
// buffers have to grow (see the "[Team 8] ... buffer grew" log lines).
//
// Checks (no loss, no duplicates, no reordering, no corruption):
// 1. Mapper state: each key 0..NUM_KEYS-1 is counted exactly REPEAT times
// 2. Mapper input: per key, records arrive in order (V2 = 0, 1, 2, ...)
// 3. Sink: receives NUM_KEYS*REPEAT records, per key counts 1, 2, ... REPEAT
//
// Env vars (optional):
//   HOLO_BATCH_SCHEDULE   time between size changes (default 500ms)
//   HOLO_COUNTER_WORK_US  fixed work per record in the counter, in µs
//                         (default 0). E.g. 20 puts the pipeline under load
//                         (queues and backpressure) while the size changes
//   HOLO_COUNTER_WORK_AFTER  Team 8: start the counter work only this long
//                         after the test started (e.g. "15s", default 0 =
//                         from the start), to make the mapper slow mid-run.
//                         The phases start about 1.3s after the test, and the
//                         [E2E] "Counter work ... starts" line shows when
//   HOLO_MAPPER_PARALLELISM  Team 8: number of statefulMapper instances
//                         (default 1). With 2+, the source's keyBy collector
//                         has one pending batch per mapper (numPending > 1)
//                         and the mappers send round robin to the one sink
//   HOLO_SOURCE_RATE      records/s the source emits. Unset = old behaviour
//                         (1ms sleep per round, ~90-100k/s). 0 = as fast as
//                         possible (natural backpressure, no fake work).
//                         E.g. 500000 = fixed high rate
//   HOLO_REPEAT           rounds of NUM_KEYS records (default 2000 = 200k
//                         records). Raise it with a high rate so the stream
//                         lasts long enough for all size changes
//   HOLO_START_BATCH      starting batch size in bytes (default 1024)
//   HOLO_PERF_OUT         folder for the performance CSV files (unset = no
//                         files). Writes <label>_timeline.csv (one row per
//                         second) and appends one row per run to summary.csv
//   HOLO_PERF_LABEL       name of the run in the CSV files (default "run")
//   HOLO_RATE_PHASES      Team 8: source rate that changes during the run, as
//                         rate:duration phases, e.g. "5000:10s,50000:10s,5000:10s".
//                         Replaces HOLO_SOURCE_RATE and HOLO_REPEAT (the record
//                         count comes from the phases). Each phase paces from
//                         its own start, so a phase the pipeline cannot keep up
//                         with just runs longer. Logs [PHASE] lines when a phase
//                         starts/ends and p50/p99/throughput per phase at the
//                         end (also phases.csv if HOLO_PERF_OUT is set)
//
// Performance (Team 8): each record carries the time the source emitted it
// (V3, ns since the test started, monotonic clock). The sink computes the
// end-to-end latency (now - V3) and logs once a second:
//   [PERF] t=5s records=19998 p50=12.31ms p99=48.10ms max=60.22ms batch_size=65536
// records = throughput in that second. batch_size is the size the schedule
// should be at (from HOLO_BATCH_SCHEDULE and SCHEDULE_SIZES), not read from
// the collectors. For fixed size runs set HOLO_BATCH_SCHEDULE=0
//
// Run (Linux / WSL only, the Kafka library needs cgo):
//   go test -count=1 -v -timeout 5m ./test/runtimeBatchSizeTest/
//   HOLO_COUNTER_WORK_US=20 go test -count=1 -v -timeout 5m ./test/runtimeBatchSizeTest/
//   HOLO_SOURCE_RATE=0 HOLO_REPEAT=50000 go test -count=1 -v -timeout 5m ./test/runtimeBatchSizeTest/
//   HOLO_BATCH_SCHEDULE=0 HOLO_RATE_PHASES="5000:10s,50000:10s,5000:10s" go test -count=1 -v -timeout 5m ./test/runtimeBatchSizeTest/

const NUM_KEYS = 100

// Rounds of NUM_KEYS records (HOLO_REPEAT), default 2000 = 200,000 records
var REPEAT = 2000

// How long the source sleeps after each round of NUM_KEYS records, so the
// stream lasts a few seconds and the size changes happen mid-stream
// (used when HOLO_SOURCE_RATE is unset)
const ROUND_SLEEP = time.Millisecond

// Default time between the scheduled batch size changes
const DEFAULT_SCHEDULE_INTERVAL = "500ms"

// Max time to wait for the sink to receive all records
const WAIT_TIMEOUT = 60 * time.Second

// Shared between the operators and the test (all run in this process)
var (
	counterWork time.Duration // fixed work per record in the counter

	// Team 8: counter work only from this time after testStart (HOLO_COUNTER_WORK_AFTER)
	counterWorkAfter     time.Duration
	counterWorkStartOnce sync.Once

	// Team 8: statefulMapper instances (HOLO_MAPPER_PARALLELISM)
	mapperParallelism = 1

	sourceRateSet bool    // HOLO_SOURCE_RATE given
	sourceRate    float64 // records/s, 0 = as fast as possible

	sinkTotal       atomic.Int64 // records received by the sink
	mapperOrderErrs atomic.Int64 // out-of-order records seen by the mapper

	sinkMu        sync.Mutex
	sinkLastCount = make(map[int64]int) // last count seen per key at the sink
	sinkOrderErrs int                   // out-of-order counts seen by the sink

	// Team 8: performance measurement
	testStart  time.Time // V3 of each record is ns since this time
	secondLats []int64   // latencies (ns) in the current second, under sinkMu
	allLats    []int64   // all latencies (ns) of the run, under sinkMu

	// ns after testStart when DeployJob returned (the collectors, and their
	// schedules, have just been set up). Base of the batch_size column
	deployedAt atomic.Int64

	// Team 8: rate phases (HOLO_RATE_PHASES), nil if not set
	ratePhases   []ratePhase
	phaseLats    [][]int64 // latencies (ns) per phase, under sinkMu
	phaseFirstNs []int64   // first sink arrival per phase (ns since testStart), under sinkMu
	phaseLastNs  []int64   // last sink arrival per phase (ns since testStart), under sinkMu
)

// Team 8: one phase of HOLO_RATE_PHASES
type ratePhase struct {
	rate       float64       // records/s
	dur        time.Duration // planned length
	startRound int           // first round of this phase
	endRound   int           // one past the last round of this phase
}

// Team 8: batch sizes of the test schedule in api/collector/batchSize.go,
// only used for the expected batch_size column. Keep in sync with it
var SCHEDULE_SIZES = []int64{65536, 131072}

func TestRuntimeBatchSize(t *testing.T) {

	// Turn on the test-only batch size schedule in the collectors (reset
	// automatically when the test ends). Keep a value given on the command line
	if os.Getenv("HOLO_BATCH_SCHEDULE") == "" {
		t.Setenv("HOLO_BATCH_SCHEDULE", DEFAULT_SCHEDULE_INTERVAL)
	}
	if us, err := strconv.Atoi(os.Getenv("HOLO_COUNTER_WORK_US")); err == nil {
		counterWork = time.Duration(us) * time.Microsecond
	}
	if s := os.Getenv("HOLO_COUNTER_WORK_AFTER"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d < 0 {
			t.Fatalf("HOLO_COUNTER_WORK_AFTER: invalid duration %q", s)
		}
		counterWorkAfter = d
	}
	if s := os.Getenv("HOLO_MAPPER_PARALLELISM"); s != "" {
		p, err := strconv.Atoi(s)
		if err != nil || p < 1 {
			t.Fatalf("HOLO_MAPPER_PARALLELISM: invalid value %q", s)
		}
		mapperParallelism = p
	}
	if rate, err := strconv.ParseFloat(os.Getenv("HOLO_SOURCE_RATE"), 64); err == nil && rate >= 0 {
		sourceRateSet = true
		sourceRate = rate
	}
	if n, err := strconv.Atoi(os.Getenv("HOLO_REPEAT")); err == nil && n > 0 {
		REPEAT = n
	}

	// Team 8: rate phases replace HOLO_SOURCE_RATE and HOLO_REPEAT
	waitTimeout := WAIT_TIMEOUT
	if s := os.Getenv("HOLO_RATE_PHASES"); s != "" {
		phases, err := parseRatePhases(s)
		if err != nil {
			t.Fatalf("HOLO_RATE_PHASES: %v", err)
		}
		ratePhases = phases
		REPEAT = phases[len(phases)-1].endRound
		phaseLats = make([][]int64, len(phases))
		phaseFirstNs = make([]int64, len(phases))
		phaseLastNs = make([]int64, len(phases))

		// Leave time for the phases plus 30s of slack
		var total time.Duration
		for _, p := range phases {
			total += p.dur
		}
		if total+30*time.Second > waitTimeout {
			waitTimeout = total + 30*time.Second
		}
	}

	rateStr := "1ms sleep per round"
	if ratePhases != nil {
		rateStr = "phases " + os.Getenv("HOLO_RATE_PHASES")
	} else if sourceRateSet && sourceRate == 0 {
		rateStr = "unthrottled"
	} else if sourceRateSet {
		rateStr = strconv.FormatFloat(sourceRate, 'f', 0, 64) + " records/s"
	}
	log.Printf("[E2E] Schedule interval %s, counter work %s (from t=%s), source rate %s, %d records, %d mapper(s)",
		os.Getenv("HOLO_BATCH_SCHEDULE"), counterWork, counterWorkAfter, rateStr, NUM_KEYS*REPEAT, mapperParallelism)

	log.Println("[E2E] Starting the deployment")
	config := configuration.Default()
	config.BatchSize = 1024 // small start: many batches, buffers grow later
	if n, err := strconv.ParseInt(os.Getenv("HOLO_START_BATCH"), 10, 64); err == nil && n > 0 {
		config.BatchSize = n
	}
	log.Printf("[E2E] Starting batch size %d bytes", config.BatchSize)
	numWorkers := 2 + mapperParallelism // Team 8: source + mappers + sink

	// Team 8: start the clock for the latency stamps and the per-second
	// performance log (before deploying, so the first records are covered)
	testStart = time.Now()
	perf := startPerfRecorder(config.BatchSize)

	_, workers, _ := testutils.DeployJob(numWorkers, query, config)
	deployedAt.Store(time.Since(testStart).Nanoseconds())

	// Wait until the sink has received every record (or time out)
	expected := int64(NUM_KEYS * REPEAT)
	streamStart := time.Now()
	deadline := time.Now().Add(waitTimeout)
	// Time until the sink has 99% of the records: leaves out the last
	// partial batches, which wait for the pending batch timer (200ms) and
	// would make the end time jump in 200ms steps
	target99 := expected * 99 / 100
	var time99 time.Duration
	for sinkTotal.Load() < expected && time.Now().Before(deadline) {
		if time99 == 0 && sinkTotal.Load() >= target99 {
			time99 = time.Since(streamStart)
		}
		time.Sleep(10 * time.Millisecond) // 10ms: resolution of the timing below
	}
	if time99 == 0 {
		time99 = time.Since(streamStart)
	}
	log.Printf("[E2E] Sink 99%%: %d records in %s (%.0f records/s)",
		target99, time99.Round(time.Millisecond),
		float64(target99)/time99.Seconds())
	// End-to-end throughput as seen by the sink
	elapsed := time.Since(streamStart)
	log.Printf("[E2E] Sink got %d records in %s (%.0f records/s)",
		sinkTotal.Load(), elapsed.Round(time.Millisecond),
		float64(sinkTotal.Load())/elapsed.Seconds())

	// Short extra wait to catch any duplicates arriving late
	time.Sleep(1 * time.Second)

	// Team 8: stop the per-second performance log
	perf.stop()

	log.Println("[E2E] Test completed")

	//************************************************************
	// CHECK CORRECTNESS
	//************************************************************

	checkMapperState(t, workers)
	checkOrderAndSink(t, expected)

	// Team 8: overall latency and throughput of the run (log + summary.csv)
	writePerfSummary(t, config.BatchSize, target99, time99)

	// Team 8: latency and throughput per rate phase (log + phases.csv)
	if ratePhases != nil {
		writePhaseSummary(t, config.BatchSize)
	}

	// No CleanUpDataFolder() here: the coordinator is still writing metrics
	// to data/metricDB, and deleting it now crashes the test process
	// (log.Fatalln in the coordinator). DeployJob cleans data/ at the start
	// of the next run
}

func query() *dataflow.Dataflow {
	query := dataflow.NewDataflow()

	// Source: each key 0..NUM_KEYS-1 once per round, V2 = round number,
	// V3 = emit time (Team 8: ns since testStart, for the latency)
	source := dataflow.NewSource[*tuple.Tuple3[int64, int, int64]](
		"source",
		func(co collector.Collector) {
			start := time.Now()

			// Team 8: current rate phase and when it started
			phase := 0
			phaseStart := start
			if ratePhases != nil {
				logPhaseStart(0)
			}

			for r := range REPEAT {
				for i := range NUM_KEYS {
					co.Emit(&tuple.Tuple3[int64, int, int64]{
						V1: int64(i),
						V2: r,
						V3: time.Since(testStart).Nanoseconds(),
					})
				}

				switch {
				case ratePhases != nil:
					// Team 8: rate phases. The deadline counts from the start
					// of the current phase, so if a phase runs late the next
					// one does not run unthrottled to catch up
					p := &ratePhases[phase]
					sent := float64((r + 1 - p.startRound) * NUM_KEYS)
					due := phaseStart.Add(time.Duration(sent / p.rate * float64(time.Second)))
					if d := time.Until(due); d > 0 {
						time.Sleep(d)
					}
					if r+1 == p.endRound {
						logPhaseEnd(phase, time.Since(phaseStart))
						if phase+1 < len(ratePhases) {
							phase++
							phaseStart = time.Now()
							logPhaseStart(phase)
						}
					}
				case !sourceRateSet:
					// Old behaviour: fixed sleep per round
					time.Sleep(ROUND_SLEEP)
				case sourceRate > 0:
					// Fixed rate: sleep only when ahead of schedule (a
					// deadline, so sleep overshoot does not lower the rate)
					sent := float64((r + 1) * NUM_KEYS)
					due := start.Add(time.Duration(sent / sourceRate * float64(time.Second)))
					if d := time.Until(due); d > 0 {
						time.Sleep(d)
					}
				default:
					// sourceRate == 0: as fast as possible, no sleep
				}
			}
			log.Printf("[E2E] Source done: %d records in %s",
				NUM_KEYS*REPEAT, time.Since(start).Round(time.Millisecond))
		},
	)
	source.SetParallelism(1)
	dataflow.AddOperator(query, source)

	keyAssigner := ka.NewKeyAssigner(func(t *tuple.Tuple3[int64, int, int64]) int64 {
		return t.V1
	})

	// Counter: counts records per key. Records of one key arrive over one
	// connection, so their round numbers (V2) must arrive in order
	counter := dataflow.NewStatefulMapper(
		"statefulMapper",
		keyAssigner,
		func(in *tuple.Tuple3[int64, int, int64], state *stateType.ValueState[*tuple.Tuple1[int]]) *tuple.Tuple3[int64, int, int64] {
			// Optional fixed work per record (HOLO_COUNTER_WORK_US)
			// Team 8: only from HOLO_COUNTER_WORK_AFTER on (default: from the start)
			if counterWork > 0 && time.Since(testStart) >= counterWorkAfter {
				counterWorkStartOnce.Do(func() {
					log.Printf("[E2E] Counter work %s per record starts at t=%.1fs",
						counterWork, time.Since(testStart).Seconds())
				})
				start := time.Now()
				for time.Since(start) < counterWork {
				}
			}

			curCount, exist := state.Get()
			if !exist {
				curCount = tuple.NewTuple1(0)
			}

			// Before incrementing, the count equals the number of earlier
			// records of this key, which is this record's round number
			if in.V2 != curCount.V1 {
				mapperOrderErrs.Add(1)
			}

			curCount.V1++
			state.Set(curCount)

			// Team 8: pass the emit time through for the latency at the sink
			return &tuple.Tuple3[int64, int, int64]{
				V1: in.V1,
				V2: curCount.V1,
				V3: in.V3,
			}
		},
	)
	counter.SetParallelism(mapperParallelism) // Team 8: was 1
	dataflow.AddOperator(query, counter)

	// Sink: per key, counts must arrive as 1, 2, 3, ... REPEAT
	sink := dataflow.NewSink("sink", func(in *tuple.Tuple3[int64, int, int64]) {
		// Team 8: end-to-end latency of this record (emit at the source ->
		// here), monotonic clock
		now := time.Since(testStart).Nanoseconds()
		lat := now - in.V3

		sinkMu.Lock()
		// Team 8: per-phase numbers. V2 is the count after this record,
		// so the record's round is V2-1
		if ratePhases != nil {
			ph := phaseOfRound(in.V2 - 1)
			phaseLats[ph] = append(phaseLats[ph], lat)
			if phaseFirstNs[ph] == 0 {
				phaseFirstNs[ph] = now
			}
			phaseLastNs[ph] = now
		}
		if in.V2 != sinkLastCount[in.V1]+1 {
			sinkOrderErrs++
		}
		sinkLastCount[in.V1] = in.V2
		secondLats = append(secondLats, lat)
		allLats = append(allLats, lat)
		sinkMu.Unlock()
		sinkTotal.Add(1)
	})
	sink.SetParallelism(1)
	dataflow.AddOperator(query, sink)

	dataflow.Add1To1Stream(query, source, counter)
	dataflow.Add1To1Stream(query, counter, sink)

	return query
}

// Check 1: the mapper's state has every key counted exactly REPEAT times
func checkMapperState(t *testing.T, workers []*worker.Worker) {

	iters := make([]stateBackend.StateIterator, 0)
	for _, w := range workers {
		if w.AssignedTask.IsSink() || w.AssignedTask.IsSource() {
			continue
		}
		iters = append(iters, w.StateService.StateBackendImpl.GetIterator())
	}

	if len(iters) != mapperParallelism {
		t.Fatal("Expect ", mapperParallelism, " stateful mapper(s), but got ", len(iters))
	}

	// Team 8: with several mappers each key must be in exactly one of them
	numKeys := 0
	seenKeys := make(map[int64]struct{})
	for _, iter := range iters {
		for iter.First(); iter.Valid(); iter.Next() {
			keyI, _, _ := varint.UnmarshalInt64(iter.Key()[constants.KeyPrefixSize:])
			valueI, _, _ := varint.UnmarshalInt(iter.Value())

			if _, dup := seenKeys[keyI]; dup {
				t.Error("Key ", keyI, " is in more than one mapper")
			}
			numKeys++
			seenKeys[keyI] = struct{}{}
			if valueI != REPEAT {
				t.Error("Expect ", REPEAT, " for key ", keyI, ", but got ", valueI)
			}
		}
	}

	if numKeys != NUM_KEYS {
		t.Error("Expect ", NUM_KEYS, " keys, but got ", numKeys)
	}
	for i := range NUM_KEYS {
		if _, ok := seenKeys[int64(i)]; !ok {
			t.Error("Expected key ", i, " not found in the state")
		}
	}
	log.Printf("[E2E] Mapper state: %d keys checked", numKeys)
}

// Checks 2 and 3: order at the mapper, totals and order at the sink
func checkOrderAndSink(t *testing.T, expected int64) {

	if n := mapperOrderErrs.Load(); n != 0 {
		t.Errorf("Mapper saw %d out-of-order records", n)
	}

	got := sinkTotal.Load()
	if got != expected {
		t.Errorf("Sink received %d records, expected %d", got, expected)
	}

	sinkMu.Lock()
	defer sinkMu.Unlock()
	if sinkOrderErrs != 0 {
		t.Errorf("Sink saw %d out-of-order counts", sinkOrderErrs)
	}
	if len(sinkLastCount) != NUM_KEYS {
		t.Errorf("Sink saw %d keys, expected %d", len(sinkLastCount), NUM_KEYS)
	}
	for key, last := range sinkLastCount {
		if last != REPEAT {
			t.Errorf("Sink: key %d ended at count %d, expected %d", key, last, REPEAT)
		}
	}
	log.Printf("[E2E] Sink: %d records, %d keys, %d order errors; mapper order errors: %d",
		got, len(sinkLastCount), sinkOrderErrs, mapperOrderErrs.Load())
}

/******************************************************************************
	          Team 8: performance measurement (latency + throughput)
******************************************************************************/

// Per-second performance log: every second, take the latencies the sink got
// in that second, log them and add a row to <label>_timeline.csv
type perfRecorder struct {
	done chan struct{}
	wg   sync.WaitGroup
}

func startPerfRecorder(startBatch int64) *perfRecorder {
	p := &perfRecorder{done: make(chan struct{})}
	interval, _ := time.ParseDuration(os.Getenv("HOLO_BATCH_SCHEDULE"))

	// Timeline CSV (only if HOLO_PERF_OUT is set)
	var csv *os.File
	if dir := os.Getenv("HOLO_PERF_OUT"); dir != "" {
		path := filepath.Join(dir, perfLabel()+"_timeline.csv")
		f, err := os.Create(path)
		if err != nil {
			log.Fatalf("[PERF] cannot create %s: %v", path, err)
		}
		fmt.Fprintln(f, "t_s,records,p50_ms,p99_ms,max_ms,batch_size")
		csv = f
		log.Printf("[PERF] writing the timeline to %s", path)
	}

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		if csv != nil {
			defer csv.Close()
		}
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		for sec := 1; ; sec++ {
			select {
			case <-p.done:
				return
			case <-ticker.C:
			}

			// Take this second's latencies
			sinkMu.Lock()
			lats := secondLats
			secondLats = nil
			sinkMu.Unlock()

			// Size the schedule should be at in the middle of this second
			// (the schedules start when the job is deployed)
			size := startBatch
			if d := deployedAt.Load(); d > 0 {
				size = expectedBatchSize(
					time.Duration(sec)*time.Second-500*time.Millisecond-time.Duration(d),
					startBatch, interval)
			}

			p50, p99, max := percentilesMs(lats)
			log.Printf("[PERF] t=%ds records=%d p50=%.2fms p99=%.2fms max=%.2fms batch_size=%d",
				sec, len(lats), p50, p99, max, size)
			if csv != nil {
				fmt.Fprintf(csv, "%d,%d,%.3f,%.3f,%.3f,%d\n",
					sec, len(lats), p50, p99, max, size)
			}
		}
	}()
	return p
}

func (p *perfRecorder) stop() {
	close(p.done)
	p.wg.Wait()
}

// Batch size the test schedule should be at, time t after the job was
// deployed: the start size, then one entry of SCHEDULE_SIZES per interval.
// Approximate: each collector starts its own schedule when it is set up,
// just before DeployJob returns
func expectedBatchSize(t time.Duration, startBatch int64, interval time.Duration) int64 {
	if interval <= 0 || t < 0 {
		return startBatch
	}
	changes := int(t / interval)
	if changes == 0 {
		return startBatch
	}
	if changes > len(SCHEDULE_SIZES) {
		changes = len(SCHEDULE_SIZES)
	}
	return SCHEDULE_SIZES[changes-1]
}

// p50, p99 and max of the latencies in ms (sorts lats). 0s if empty
func percentilesMs(lats []int64) (float64, float64, float64) {
	if len(lats) == 0 {
		return 0, 0, 0
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	q := func(p float64) float64 {
		return float64(lats[int(p*float64(len(lats)-1))]) / 1e6
	}
	return q(0.50), q(0.99), q(1.0)
}

func perfLabel() string {
	if l := os.Getenv("HOLO_PERF_LABEL"); l != "" {
		return l
	}
	return "run"
}

// Overall numbers of the run: logged, and appended as one row to
// summary.csv (if HOLO_PERF_OUT is set). Called after the correctness
// checks, so pass says whether they passed
func writePerfSummary(t *testing.T, startBatch int64, target99 int64, time99 time.Duration) {
	sinkMu.Lock()
	lats := allLats
	sinkMu.Unlock()

	p50, p99, max := percentilesMs(lats)
	throughput := float64(target99) / time99.Seconds()
	rate := os.Getenv("HOLO_SOURCE_RATE")
	if rate == "" {
		rate = "unset"
	}
	// Team 8: phases instead of a fixed rate (';' so the CSV stays valid)
	if s := os.Getenv("HOLO_RATE_PHASES"); s != "" {
		rate = strings.ReplaceAll(s, ",", ";")
	}
	pass := !t.Failed()

	log.Printf("[PERF] overall: label=%s records=%d time99=%.3fs throughput=%.0f records/s p50=%.2fms p99=%.2fms max=%.2fms pass=%v",
		perfLabel(), len(lats), time99.Seconds(), throughput, p50, p99, max, pass)

	dir := os.Getenv("HOLO_PERF_OUT")
	if dir == "" {
		return
	}
	path := filepath.Join(dir, "summary.csv")
	_, statErr := os.Stat(path)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Errorf("[PERF] cannot open %s: %v", path, err)
		return
	}
	defer f.Close()
	if os.IsNotExist(statErr) {
		fmt.Fprintln(f, "label,start_batch,schedule,rate,records,time99_s,throughput_rps,p50_ms,p99_ms,max_ms,pass")
	}
	fmt.Fprintf(f, "%s,%d,%s,%s,%d,%.3f,%.0f,%.3f,%.3f,%.3f,%v\n",
		perfLabel(), startBatch, os.Getenv("HOLO_BATCH_SCHEDULE"), rate,
		len(lats), time99.Seconds(), throughput, p50, p99, max, pass)
	log.Printf("[PERF] appended the summary to %s", path)
}

/******************************************************************************
		          Team 8: rate phases (HOLO_RATE_PHASES)
******************************************************************************/

// Parses "5000:10s,50000:10s,5000:10s" into phases. Each phase gets
// rate*duration records, rounded to whole rounds of NUM_KEYS (at least 1)
func parseRatePhases(s string) ([]ratePhase, error) {
	var phases []ratePhase
	round := 0
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		rateStr, durStr, ok := strings.Cut(part, ":")
		if !ok {
			return nil, fmt.Errorf("phase %q: want rate:duration", part)
		}
		rate, err := strconv.ParseFloat(rateStr, 64)
		if err != nil || rate <= 0 {
			return nil, fmt.Errorf("phase %q: rate must be a number > 0", part)
		}
		dur, err := time.ParseDuration(durStr)
		if err != nil || dur <= 0 {
			return nil, fmt.Errorf("phase %q: bad duration", part)
		}
		rounds := int(math.Round(rate * dur.Seconds() / NUM_KEYS))
		if rounds < 1 {
			rounds = 1
		}
		phases = append(phases, ratePhase{
			rate:       rate,
			dur:        dur,
			startRound: round,
			endRound:   round + rounds,
		})
		round += rounds
	}
	return phases, nil
}

// Phase that round r belongs to
func phaseOfRound(r int) int {
	for i, p := range ratePhases {
		if r < p.endRound {
			return i
		}
	}
	return len(ratePhases) - 1
}

func logPhaseStart(i int) {
	p := ratePhases[i]
	log.Printf("[PHASE] %d/%d start at t=%.1fs: %.0f records/s for %s (%d records)",
		i+1, len(ratePhases), time.Since(testStart).Seconds(),
		p.rate, p.dur, (p.endRound-p.startRound)*NUM_KEYS)
}

// took > planned means the pipeline could not keep up with this rate
func logPhaseEnd(i int, took time.Duration) {
	p := ratePhases[i]
	records := (p.endRound - p.startRound) * NUM_KEYS
	log.Printf("[PHASE] %d/%d end at t=%.1fs: took %s (planned %s), source rate %.0f records/s",
		i+1, len(ratePhases), time.Since(testStart).Seconds(),
		took.Round(time.Millisecond), p.dur, float64(records)/took.Seconds())
}

// Latency and sink throughput per phase (by the phase the record was emitted
// in): logged, and appended to phases.csv if HOLO_PERF_OUT is set
func writePhaseSummary(t *testing.T, startBatch int64) {
	type row struct {
		records            int
		throughput         float64
		p50, p99, maxLatMs float64
	}
	rows := make([]row, len(ratePhases))

	sinkMu.Lock()
	for i := range ratePhases {
		lats := phaseLats[i]
		r := row{records: len(lats)}
		if span := phaseLastNs[i] - phaseFirstNs[i]; span > 0 && len(lats) > 1 {
			r.throughput = float64(len(lats)-1) / (float64(span) / 1e9)
		}
		r.p50, r.p99, r.maxLatMs = percentilesMs(lats)
		rows[i] = r
	}
	sinkMu.Unlock()

	for i, r := range rows {
		log.Printf("[PHASE] summary %d/%d (%.0f records/s for %s): records=%d throughput=%.0f records/s p50=%.2fms p99=%.2fms max=%.2fms",
			i+1, len(ratePhases), ratePhases[i].rate, ratePhases[i].dur,
			r.records, r.throughput, r.p50, r.p99, r.maxLatMs)
	}

	dir := os.Getenv("HOLO_PERF_OUT")
	if dir == "" {
		return
	}
	path := filepath.Join(dir, "phases.csv")
	_, statErr := os.Stat(path)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Errorf("[PHASE] cannot open %s: %v", path, err)
		return
	}
	defer f.Close()
	if os.IsNotExist(statErr) {
		fmt.Fprintln(f, "label,start_batch,phase,rate,duration_s,records,throughput_rps,p50_ms,p99_ms,max_ms,pass")
	}
	for i, r := range rows {
		fmt.Fprintf(f, "%s,%d,%d,%.0f,%.1f,%d,%.0f,%.3f,%.3f,%.3f,%v\n",
			perfLabel(), startBatch, i+1, ratePhases[i].rate,
			ratePhases[i].dur.Seconds(), r.records, r.throughput,
			r.p50, r.p99, r.maxLatMs, !t.Failed())
	}
	log.Printf("[PHASE] appended the phase summary to %s", path)
}
