package batching

import (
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
//   HOLO_MAP_DELAY_US / HOLO_DELAY_FILE: extra per-record cost, see helpers.go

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
			burn() // optional extra cost, used to slow one worker
			out := *in
			return &out
		},
	)
	mapper.SetParallelism(envInt("HOLO_MAP_PARALLELISM", 2))
	dataflow.AddOperator(df, mapper)

	keepPct := int64(envInt("HOLO_FILTER_KEEP_PCT", 50))
	filter := dataflow.NewFilter(
		"filter",
		func(in *Record) bool {
			spin(filterWork)
			return in.V2%100 < keepPct
		},
	)
	filter.SetParallelism(envInt("HOLO_FILTER_PARALLELISM", 2))
	dataflow.AddOperator(df, filter)

	sink := dataflow.NewSink("sink", newLatencySink())
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	dataflow.Add1To1Stream(df, source, mapper)
	dataflow.Add1To1Stream(df, mapper, filter)
	dataflow.Add1To1Stream(df, filter, sink)

	return df
}
