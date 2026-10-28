package mapFilterPipeline

import (
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/tuple"
	kk "github.com/CS-551/HoloStream/kafka"
)

// KafkaSource -> Map -> Filter -> Sink

//
// Record fields:
// V1 = creation timestamp in nanoseconds
// V2 = sequence number
// V3 = payload
//
// Environment variables:
// HOLO_KAFKA_TOPIC
// HOLO_MAP_PARALLELISM
// HOLO_FILTER_PARALLELISM
// HOLO_FILTER_KEEP_PCT
// HOLO_MAP_DELAY_US
// HOLO_DELAY_FILE


type Record = tuple.Tuple3[int64, int64, string]

const (
	mapWork    = 100 * time.Microsecond // fixed work per record in the map
	filterWork = 20 * time.Microsecond  // fixed work per record in the filter
)

func KafkaMapFilterDataflow() *dataflow.Dataflow {

	df := dataflow.NewDataflow()

	// Kafka Source
	source := dataflow.NewKafkaSource[*Record](
		"kafkaSource",
		envStr("HOLO_KAFKA_TOPIC", "spike6"),
		kk.DefaultKafkaConsumerConfig(),
	)
	source.SetParallelism(1)
	dataflow.AddOperator(df, source)


	// Map Operator
	mapper := dataflow.NewMapper(
		"mapper",
		func(in *Record) *Record {
			spin(mapWork)
			burn()
			out := *in
         return &out
		},
	)
	mapper.SetParallelism(envInt("HOLO_MAP_PARALLELISM", 1))
	dataflow.AddOperator(df, mapper)

	// Filter operator
	keepPct := int64(envInt("HOLO_FILTER_KEEP_PCT", 50))


	filter := dataflow.NewFilter(
		"filter",
		func(in *Record) bool {
			spin(filterWork)
			return in.V2%100 < keepPct
		},
	)


	filter.SetParallelism(envInt("HOLO_FILTER_PARALLELISM",1))
	dataflow.AddOperator(df, filter)

	sink := dataflow.NewSink("sink", newLatencySink())
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	dataflow.Add1To1Stream(df, source, mapper)
	dataflow.Add1To1Stream(df, mapper, filter)
	dataflow.Add1To1Stream(df, filter, sink)

	return df
}
