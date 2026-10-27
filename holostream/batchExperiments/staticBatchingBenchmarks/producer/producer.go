package main

import (
	"flag"
	"strings"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/batchExperiments/staticBatchingBenchmarks"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Kafka producer for the static batching benchmarks. Produces records at a
// constant rate, spread evenly over time (a small group every tick).
// Record format: V1 = creation time (ns), V2 = sequence number,
// V3 = filler payload of -size bytes

const TICK = 10 * time.Millisecond

func main() {

	rate := flag.Float64("rate", 3000, "records per second")
	duration := flag.Duration("duration", 3*time.Minute, "how long to produce")
	topic := flag.String(
		"topic",
		staticBatchingBenchmarks.BASELINE_DEFAULT_TOPIC,
		"Kafka topic",
	)
	size := flag.Int(
		"size",
		staticBatchingBenchmarks.BASELINE_DEFAULT_PAYLOAD_SIZE,
		"payload size in bytes",
	)
	flag.Parse()

	// Same filler string for every record - only its size matters
	payload := strings.Repeat("x", *size)

	// Kafka producer configuration
	cfg := kk.DefaultKafkaProducerConfig()

	// Define the record generation function
	sourceFunc := func(out collector.Collector) {
		perTick := *rate * TICK.Seconds()
		var due float64
		var seq int64
		start := time.Now()

		for k := 1; time.Since(start) < *duration; k++ {
			due += perTick
			for ; seq < int64(due); seq++ {
				out.Emit(&staticBatchingBenchmarks.BaselineRecord{
					V1: time.Now().UnixNano(), // creation time
					V2: seq,                   // sequence number
					V3: payload,               // filler payload
				})
			}
			// Sleep until the next tick on a fixed schedule (no drift)
			time.Sleep(time.Until(start.Add(time.Duration(k) * TICK)))
		}
	}

	// Initialize the Kafka producer with output message type of Tuple3.
	// Producer is responsible for creating the Kafka topic if it does not
	// already exist.
	p := kk.NewKafkaProducer[*staticBatchingBenchmarks.BaselineRecord](
		*topic,
		0, // partition index
		1, // number of partitions
		cfg,
		sourceFunc,
	)
	p.Run()
}
