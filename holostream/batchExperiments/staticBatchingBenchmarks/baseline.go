package staticBatchingBenchmarks

import (
	"os"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	kk "github.com/CS-551/HoloStream/kafka"

	"github.com/CS-551/HoloStream/batchExperiments/benchkit"
)

// Record format shared with the producer:
// V1 = creation time (ns), V2 = sequence number, V3 = filler payload that
// controls the record size (~100 bytes payload -> ~113 bytes per record)
type BaselineRecord = tuple.Tuple3[int64, int64, string]

const (
	//for the keyby baseline, we have 128 keys, so that we can have a good distribution of records across the workers
	BASELINE_NUM_KEYS = 128
	//just dummy prcossing time to simulate work done in the operators
	BASELINE_MAP_WORK      = 50 * time.Microsecond
	BASELINE_WORKER_WORK   = 200 * time.Microsecond
	BASELINE_DEFAULT_TOPIC = "keyby-baseline"
	//padding for the record to make a a record of realistic record size (~100 bytes)
	BASELINE_DEFAULT_PAYLOAD_SIZE = 100
)

func Keyby_Baseline_Query() *dataflow.Dataflow {

	df := dataflow.NewDataflow()

	// Topic is set per run so every case starts with a fresh topic.
	// Team 8: HOLO_KAFKA_TOPIC like the other pipelines (the multi-node
	// scripts pass only HOLO_* variables to the workers); TOPIC still works
	topic := os.Getenv("HOLO_KAFKA_TOPIC")
	if topic == "" {
		topic = os.Getenv("TOPIC")
	}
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
			// Holostream reuses input so output must not point to it
			out := *in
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

	// Define Stateful Mapper (worker 1 and worker 2) - fake work + count per key
	worker := dataflow.NewStatefulMapper(
		"worker",
		keyAssigner,
		func(
			in *BaselineRecord,
			state *stateType.ValueState[*tuple.Tuple1[int]],
		) *BaselineRecord {

			baselineBusyWait(BASELINE_WORKER_WORK)

			count, exist := state.Get()
			if !exist {
				count = tuple.NewTuple1(0)
			}
			count.V1++
			state.Set(count)
			// Return a copy like mapper
			out := *in
			return &out
		},
	)
	worker.SetParallelism(2)
	dataflow.AddOperator(df, worker)

	// Define Sink - end-to-end latency and record count, logged every second
	// (Team 8: shared latency log, see batchExperiments/benchkit)
	lat := benchkit.NewLatencySink()
	sink := dataflow.NewSink("sink", func(in *BaselineRecord) {
		lat.Observe(in.V1)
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
