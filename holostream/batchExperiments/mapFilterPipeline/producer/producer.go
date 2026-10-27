package main

import (
	"flag"
	"strings"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/batchExperiments/mapFilterPipeline"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Kafka producer for the kafka-map-filter pipeline. Emits at a constant rate,
// spread evenly: a small group of records every 10ms tick (no bursts).
//
//   ./bin/batchingProducer -rate 3000 -duration 2m -topic kmf -size 100

const tick = 10 * time.Millisecond

func main() {
	rate := flag.Float64("rate", 3000, "records per second")
	duration := flag.Duration("duration", 3*time.Minute, "how long to produce")
	topic := flag.String("topic", "kmf", "Kafka topic (must match HOLO_KAFKA_TOPIC)")
	size := flag.Int("size", 100, "payload size in bytes")
	flag.Parse()

	payload := strings.Repeat("x", *size)

	emitLoop := func(out collector.Collector) {
		perTick := *rate * tick.Seconds()
		var due float64
		var seq int64
		start := time.Now()

		for k := 1; time.Since(start) < *duration; k++ {
			due += perTick
			for ; seq < int64(due); seq++ {
				out.Emit(&batching.Record{
					V1: time.Now().UnixNano(), // creation time
					V2: seq,                   // sequence number
					V3: payload,               // filler
				})
			}
			// Fixed schedule, so sleeping does not accumulate drift
			time.Sleep(time.Until(start.Add(time.Duration(k) * tick)))
		}
	}

	// Creates the topic if it does not exist
	p := kk.NewKafkaProducer[*batching.Record](
		*topic,
		0, // partition index
		1, // number of partitions
		kk.DefaultKafkaProducerConfig(),
		emitLoop,
	)
	p.Run()
}
