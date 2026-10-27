package main

import (
	"flag"
	"log"
	"strings"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/batchExperiments/staticBatchingBenchmarks"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Producer workloads for the KeyBy static-batching benchmark.
// Record format: V1 = creation time (ns), V2 = sequence number,
// V3 = filler payload.
const TICK = 10 * time.Millisecond

func main() {

	// Select the workload pattern and configure its input rates and duration.
	// Workload 1 maintains a constant rate, while workload 3 simulates
	// an initial period, a traffic spike, and recovery.
	workload := flag.Int("workload", 1, "workload ID: 1=constant rate, 3=spike and recovery")
	rate := flag.Float64("rate", 3000, "records per second for workload 1")
	duration := flag.Duration("duration", 60*time.Second, "total production duration")
	topic := flag.String("topic", staticBatchingBenchmarks.BASELINE_DEFAULT_TOPIC, "Kafka topic")
	size := flag.Int("size", staticBatchingBenchmarks.BASELINE_DEFAULT_PAYLOAD_SIZE, "payload size in bytes")

	initialRate := flag.Float64("initial-rate", 4000, "workload 3 initial records/sec")
	spikeRate := flag.Float64("spike-rate", 8000, "workload 3 spike records/sec")
	recoveryRate := flag.Float64("recovery-rate", 3000, "workload 3 recovery records/sec")
	initialDuration := flag.Duration("initial-duration", 10*time.Second, "workload 3 initial phase duration")
	spikeDuration := flag.Duration("spike-duration", 30*time.Second, "workload 3 spike phase duration")
	recoveryDuration := flag.Duration("recovery-duration", 20*time.Second, "workload 3 recovery phase duration")
	flag.Parse()

	// Validate the configuration before starting the producer so invalid
	// rates, durations, or workload IDs do not produce misleading results.
	if *duration <= 0 {
		log.Fatal("-duration must be positive")
	}
	if *size < 0 {
		log.Fatal("-size cannot be negative")
	}
	if *workload != 1 && *workload != 3 {
		log.Fatalf("unsupported workload ID %d (supported: 1=constant, 3=spike/recovery)", *workload)
	}
	if *workload == 1 && *rate <= 0 {
		log.Fatal("-rate must be positive for workload 1")
	}
	if *workload == 3 {
		if *initialRate <= 0 || *spikeRate <= 0 || *recoveryRate <= 0 {
			log.Fatal("all workload 3 rates must be positive")
		}
		if *initialDuration <= 0 || *spikeDuration <= 0 || *recoveryDuration <= 0 {
			log.Fatal("all workload 3 phase durations must be positive")
		}

		// Ensure the three phases cover the entire experiment duration.
		phaseTotal := *initialDuration + *spikeDuration + *recoveryDuration

		if phaseTotal != *duration {
			log.Fatalf("workload 3 phase durations total %s, but -duration is %s; make them equal", phaseTotal, *duration)
		}
	}

	// Create a reusable payload and load the default Kafka producer settings.
	payload := strings.Repeat("x", *size)
	cfg := kk.DefaultKafkaProducerConfig()

	if *workload == 1 {
		log.Printf("[WORKLOAD] id=1 type=constant rate=%.0f records/sec duration=%s topic=%s", *rate, *duration, *topic)
	} else {
		log.Printf("[WORKLOAD] id=3 type=spike topic=%s total=%s", *topic, *duration)
		log.Printf("[PHASE] initial duration=%s rate=%.0f records/sec", *initialDuration, *initialRate)
		log.Printf("[PHASE] spike duration=%s rate=%.0f records/sec", *spikeDuration, *spikeRate)
		log.Printf("[PHASE] recovery duration=%s rate=%.0f records/sec", *recoveryDuration, *recoveryRate)
	}

	sourceFunc := func(out collector.Collector) {

		// Track the number of records scheduled for emission and assign each
		// record a sequence number so the total output can be counted
		var due float64
		var seq int64
		start := time.Now()

		for tick := 1; time.Since(start) < *duration; tick++ {
			elapsed := time.Since(start)

			// Determine the target input rate for the current point in the run.
			// Workload 3 changes rates at phase boundaries to simulate a traffic spike
			currentRate := *rate
			if *workload == 3 {
				switch {
				case elapsed < *initialDuration:
					currentRate = *initialRate
				case elapsed < *initialDuration+*spikeDuration:
					currentRate = *spikeRate
				default:
					currentRate = *recoveryRate
				}
			}

			// Accumulate the number of records expected during this tick.
			// The fractional remainder carries forward, allowing rates that do not
			// correspond to a whole number of records per tick.
			due += currentRate * TICK.Seconds()

			// Emit records until the number produced catches up with the target
			// calculated from the configured input rate.
			for float64(seq) < due {
				out.Emit(&staticBatchingBenchmarks.BaselineRecord{
					V1: time.Now().UnixNano(),
					V2: seq,
					V3: payload,
				})
				seq++
			}

			// Keep a fixed tick schedule rather than sleeping for a full tick
			// after each emission loop.
			time.Sleep(time.Until(start.Add(time.Duration(tick) * TICK)))
		}
		log.Printf("[WORKLOAD] finished id=%d records_emitted=%d elapsed=%s", *workload, seq, time.Since(start).Round(time.Millisecond))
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
