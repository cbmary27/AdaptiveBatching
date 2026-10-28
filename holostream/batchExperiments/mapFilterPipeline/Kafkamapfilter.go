package batching

import (
	"log"
	"os"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/tuple"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Producer -> Kafka -> KafkaSource -> Map (x2) -> Filter (x2) -> Sink
//
// Both hops use the round-robin collector (one pending batch per sender).
//
// Record: V1 = creation time (ns), V2 = sequence number, V3 = filler payload
// The sink uses V1 to log end-to-end latency (see latency.go).
//
// Env knobs (same value for the coordinator and ALL workers):
//   HOLO_MAP_PARALLELISM     default 2
//   HOLO_FILTER_PARALLELISM  default 2
//   HOLO_FILTER_KEEP_PCT     default 50 (% of records the filter keeps)
//   HOLO_KAFKA_TOPIC         default "kmf" (must match the producer -topic)
//   HOLO_MAP_DELAY_US / HOLO_DELAY_FILE: commented out, see helpers.go
//
// Straggler knobs (set ONLY on the worker process whose filter should be slow):
//   ARTIFICIAL_DELAY        extra per-record work in the filter, e.g. 100us
//   ARTIFICIAL_DELAY_AFTER  start the delay this long after the first record

type Record = tuple.Tuple3[int64, int64, string]

const (
	mapWork    = 100 * time.Microsecond // fixed work per record in the map
	filterWork = 20 * time.Microsecond  // fixed work per record in the filter
)

func KafkaMapFilterDataflow() *dataflow.Dataflow {

	df := dataflow.NewDataflow()

	source := dataflow.NewKafkaSource[*Record](
		"kafkaSource",
		envStr("HOLO_KAFKA_TOPIC", "kmf"),
		kk.DefaultKafkaConsumerConfig(),
	)
	source.SetParallelism(1)
	dataflow.AddOperator(df, source)

	mapper := dataflow.NewMapper(
		"mapper",
		func(in *Record) *Record {
			spin(mapWork)
			// burn() // optional extra cost, used to slow one worker
			out := *in // copy: the input record belongs to a reused batch pool
			return &out
		},
	)
	mapper.SetParallelism(envInt("HOLO_MAP_PARALLELISM", 1))
	dataflow.AddOperator(df, mapper)

	// Straggler experiments: extra per-record work for the filter task in this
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

	keepPct := int64(envInt("HOLO_FILTER_KEEP_PCT", 50))
	filter := dataflow.NewFilter(
		"filter",
		func(in *Record) bool {
			spin(filterWork)

			if artificialDelay > 0 {
				if firstRecord.IsZero() {
					firstRecord = time.Now()
				}
				if time.Since(firstRecord) >= artificialDelayAfter {
					busyWork(artificialDelay, in.V3)
				}
			}

			return in.V2%100 < keepPct
		},
	)
	filter.SetParallelism(envInt("HOLO_FILTER_PARALLELISM", 1))
	dataflow.AddOperator(df, filter)

	sink := dataflow.NewSink("sink", newLatencySink())
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	dataflow.Add1To1Stream(df, source, mapper)
	dataflow.Add1To1Stream(df, mapper, filter)
	dataflow.Add1To1Stream(df, filter, sink)

	return df
}
