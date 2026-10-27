package staticBatchingBenchmarks

import (
	"log"
	"os"
	"sort"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Record format shared with the producer:
// V1 = creation time (ns), V2 = sequence number, V3 = filler payload that
// controls the record size (~100 bytes payload -> ~113 bytes per record)
type BaselineRecord = tuple.Tuple3[int64, int64, string]

const (
	//for the keyby baseline, we have 128 keys, so that we can have a good distribution of records across the workers
	BASELINE_NUM_KEYS             = 128
	//just dummy prcossing time to simulate work done in the operators
	BASELINE_MAP_WORK             = 50 * time.Microsecond
	BASELINE_WORKER_WORK          = 200 * time.Microsecond
	BASELINE_DEFAULT_TOPIC        = "keyby-baseline"
	//padding for the record to make a a record of realistic record size (~100 bytes)
	BASELINE_DEFAULT_PAYLOAD_SIZE = 100
)

func Keyby_Baseline_Query() *dataflow.Dataflow {

	df := dataflow.NewDataflow()

	// Topic is set per run so every case starts with a fresh topic
	topic := os.Getenv("TOPIC")
	if topic == "" {
		topic = BASELINE_DEFAULT_TOPIC
	}

	// Define Kafka Source
	source := dataflow.NewKafkaSource[*BaselineRecord](
		"source",
		topic,
		kk.DefaultKafkaConsumerConfig(),
	)
	source.SetParallelism(1)
	dataflow.AddOperator(df, source)

	// Define Map - light work, passes the record through
	mapper := dataflow.NewMapper(
		"mapper",
		func(in *BaselineRecord) *BaselineRecord {
			// simulating work to be done
			baselineBusyWait(BASELINE_MAP_WORK)
			out := *in // copy: the input record belongs to a reused batch pool
			return &out
		},
	)
	mapper.SetParallelism(1)
	dataflow.AddOperator(df, mapper)

	// Define key assigner - key = sequence number mod number of keys
	keyAssigner := ka.NewKeyAssigner(
		func(t *BaselineRecord) int64 {
			return t.V2 % BASELINE_NUM_KEYS
		},
	)

	// Straggler experiments: extra per-record work for the worker task in this
	// process only, starting a while after its first record.
	// e.g. ARTIFICIAL_DELAY=100us ARTIFICIAL_DELAY_AFTER=60s (both optional,
	// missing or invalid values mean no delay / start immediately)
	artificialDelay, _ := time.ParseDuration(os.Getenv("ARTIFICIAL_DELAY"))
	artificialDelayAfter, _ := time.ParseDuration(
		os.Getenv("ARTIFICIAL_DELAY_AFTER"),
	)
	if artificialDelay > 0 {
		log.Printf(
			"[Straggler] ARTIFICIAL_DELAY=%v after %v\n",
			artificialDelay,
			artificialDelayAfter,
		)
	}
	var firstRecord time.Time

	// Define Stateful Mapper (worker 1 and worker 2) - fake work + count per key
	worker := dataflow.NewStatefulMapper(
		"worker",
		keyAssigner,
		func(
			in *BaselineRecord,
			state *stateType.ValueState[*tuple.Tuple1[int]],
		) *BaselineRecord {

			baselineBusyWait(BASELINE_WORKER_WORK)

			if artificialDelay > 0 {
				if firstRecord.IsZero() {
					firstRecord = time.Now()
				}
				if time.Since(firstRecord) >= artificialDelayAfter {
					baselineBusyWait(artificialDelay)
				}
			}

			count, exist := state.Get()
			if !exist {
				count = tuple.NewTuple1(0)
			}
			count.V1++
			state.Set(count)

			out := *in // copy: the input record belongs to a reused batch pool
			return &out
		},
	)
	worker.SetParallelism(2)
	dataflow.AddOperator(df, worker)

	// Define Sink - end-to-end latency and record count, logged every second
	var latencies []int64
	var total int64
	lastPrint := time.Now()
	sink := dataflow.NewSink("sink", func(in *BaselineRecord) {
		latencies = append(latencies, time.Now().UnixNano()-in.V1)
		total++
		if time.Since(lastPrint) >= time.Second {
			logLatency(latencies, total)
			latencies = latencies[:0]
			lastPrint = time.Now()
		}
	})
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	// Connect Source -> Map -> (keyby) Worker x2 -> Sink
	dataflow.Add1To1Stream(df, source, mapper)
	dataflow.Add1To1Stream(df, mapper, worker)
	dataflow.Add1To1Stream(df, worker, sink)

	return df
}

func baselineBusyWait(d time.Duration) {
	end := time.Now().Add(d)
	for time.Now().Before(end) {
	}
}

// Log format: [SINK] unix_ms,count_in_window,total,p50_ms,p99_ms,max_ms
func logLatency(lat []int64, total int64) {
	if len(lat) == 0 {
		return
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p := func(q float64) float64 {
		return float64(lat[int(q*float64(len(lat)-1))]) / 1e6
	}
	log.Printf(
		"[SINK] %d,%d,%d,%.2f,%.2f,%.2f\n",
		time.Now().UnixMilli(), len(lat), total, p(0.50), p(0.99), p(1.0),
	)
}
