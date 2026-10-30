package main

import (
	"flag"
	"log"
	"strings"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	batching "github.com/CS-551/HoloStream/batchExperiments/mapFilterPipeline"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Kafka producer for the kafka-map-filter pipeline. Emits at a constant rate,
// spread evenly: a small group of records every 10ms tick (no bursts).
//
//   ./bin/batchingProducer -rate 3000 -duration 2m -topic kmf -size 100

const tick = 10 * time.Millisecond

func main() {
	workload := flag.String("workload", "constant", "constant or spike",)
	rate := flag.Float64("rate", 3000, "records per second")
	duration := flag.Duration("duration", 3*time.Minute, "total production duration",)
	topic := flag.String("topic", "kmf", "Kafka topic")
	size := flag.Int("size", 100, "payload size in bytes")
	initialRate := flag.Float64("initial-rate", 4000, "initial records per second",)
	initialDuration := flag.Duration("initial-duration", 3*time.Minute, "initial phase duration",)
	spikeRate := flag.Float64(
		"spike-rate", 12000, "spike records per second",
	)
	spikeDuration := flag.Duration(
		"spike-duration", 35*time.Second, "spike phase duration",
	)
	recoveryRate := flag.Float64(
		"recovery-rate", 3000, "recovery records per second",
	)
	recoveryDuration := flag.Duration(
		"recovery-duration", 85*time.Second, "recovery phase duration",
	)

	flag.Parse()

	if *duration <= 0 {
		log.Fatal("-duration must be positive")
	}
	if *size < 0 {
		log.Fatal("-size cannot be negative")
	}

	switch *workload {
	case "constant":
		if *rate <= 0 {
			log.Fatal("-rate must be positive")
		}

	case "spike":
		if *initialRate <= 0 ||
			*spikeRate <= 0 ||
			*recoveryRate <= 0 {
			log.Fatal("all workload rates must be positive")
		}

		if *initialDuration <= 0 ||
			*spikeDuration <= 0 ||
			*recoveryDuration <= 0 {
			log.Fatal("all phase durations must be positive")
		}

		phaseTotal := *initialDuration +
			*spikeDuration +
			*recoveryDuration

		if phaseTotal != *duration {
			log.Fatalf(
				"phase durations total %s, but total duration is %s",
				phaseTotal, *duration,
			)
		}

	default:
		log.Fatalf("unknown workload: %s", *workload)
	}

	payload := strings.Repeat("x", *size)
	cfg := kk.DefaultKafkaProducerConfig()

	emitLoop := func(out collector.Collector) {
		var due float64
		var seq int64
		start := time.Now()

		for tickNumber := 1; time.Since(start) < *duration; tickNumber++ {
			elapsed := time.Since(start)
			currentRate := *rate

			if *workload == "spike" {
				switch {
				case elapsed < *initialDuration:
					currentRate = *initialRate

				case elapsed < *initialDuration+*spikeDuration:
					currentRate = *spikeRate

				default:
					currentRate = *recoveryRate
				}
			}

			// Accumulate the number of records due this tick.
			due += currentRate * tick.Seconds()

			// Emit all records currently due.
			for float64(seq) < due {
				out.Emit(&batching.Record{
					V1: time.Now().UnixNano(),
					V2: seq,
					V3: payload,
				})
				seq++
			}

			// Maintain deadlines relative to the original start time.
			time.Sleep(
				time.Until(start.Add(time.Duration(tickNumber) * tick)),
			)
		}

		log.Printf(
			"[WORKLOAD] finished type=%s records_emitted=%d elapsed=%s",
			*workload, seq, time.Since(start).Round(time.Millisecond),
		)
	}

	p := kk.NewKafkaProducer[*batching.Record](
		*topic,
		0, // partition index
		1, // partition count
		cfg,
		emitLoop,
	)

	p.Run()
}