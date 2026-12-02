package main

import (
	"bufio"
	"flag"
	"log"
	"os"
	"strings"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	taxi "github.com/CS-551/HoloStream/batchExperiments/taxiPipeline"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Team 8: Kafka producer for the taxi pipeline. Replays the trips CSV (header
// skipped, looping over the file) one line per record, at the rate of the
// current phase, spread evenly: the records due every 10 ms tick.
//
//   ./bin/taxiProducer -topic taxi -phases "20000:60s,80000:30s,10000:60s"

const tick = 10 * time.Millisecond

func main() {
	topic := flag.String("topic", "taxi", "Kafka topic")
	file := flag.String("file", "./query/taxi/tripData/taxi_trips.csv", "trips CSV")
	phasesStr := flag.String("phases", "10000:60s", "rate:duration,... (records/s)")
	flag.Parse()

	phases, err := taxi.ParsePhases(*phasesStr)
	if err != nil {
		log.Fatalf("-phases: %v", err)
	}
	lines := readLines(*file)
	log.Printf("[WORKLOAD] %d trip lines from %s, phases %s", len(lines), *file, *phasesStr)

	emitLoop := func(out collector.Collector) {
		var due float64
		var seq int64
		start := time.Now()
		tickNumber := 0

		for i, ph := range phases {
			phaseStart := time.Now()
			log.Printf("[PHASE] %d/%d start: %.0f records/s for %s", i+1, len(phases), ph.Rate, ph.Duration)
			for time.Since(phaseStart) < ph.Duration {
				tickNumber++
				due += ph.Rate * tick.Seconds()
				for float64(seq) < due {
					out.Emit(&taxi.Line{
						V1: time.Now().UnixNano(),
						V2: seq,
						V3: lines[seq%int64(len(lines))],
					})
					seq++
				}
				// Deadlines relative to the start, so delays do not add up
				time.Sleep(time.Until(start.Add(time.Duration(tickNumber) * tick)))
			}
		}

		log.Printf("[WORKLOAD] finished records_emitted=%d elapsed=%s",
			seq, time.Since(start).Round(time.Millisecond))
	}

	p := kk.NewKafkaProducer[*taxi.Line](
		*topic,
		0, // partition index
		1, // partition count
		kk.DefaultKafkaProducerConfig(),
		emitLoop,
	)
	p.Run()
}

// All data lines of the CSV (the header is skipped)
func readLines(path string) []string {
	f, err := os.Open(path)
	if err != nil {
		log.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()

	var lines []string
	sc := bufio.NewScanner(f)
	first := true
	for sc.Scan() {
		if first {
			first = false
			continue
		}
		// a Windows checkout has CRLF line endings: drop the \r too
		if line := strings.TrimRight(sc.Text(), "\r"); line != "" {
			lines = append(lines, line)
		}
	}
	if err := sc.Err(); err != nil {
		log.Fatalf("read %s: %v", path, err)
	}
	if len(lines) == 0 {
		log.Fatalf("no trip lines in %s", path)
	}
	return lines
}
