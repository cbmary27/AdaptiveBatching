// Team 8: one Kafka producer for every benchmark pipeline (keyby, map-filter,
// taxi). All three read the same record type from Kafka,
// Tuple3[int64, int64, string]:
//
//	V1 = creation time (unix ns), for the end-to-end latency at the sink
//	V2 = sequence number (0, 1, 2, ...)
//	V3 = payload: a filler string of -size bytes, or the next line of -file
//
// The load is a list of phases "rate:duration,..." (records/s), e.g.
// "20000:60s,80000:30s". Records are spread evenly: the records due are sent
// every 10 ms tick. A constant load is one phase.
//
//	./bin/benchProducer -topic t1 -phases "5000:60s" -payload filler -size 100
//	./bin/benchProducer -topic t1 -phases "5000:60s" -payload file -file query/taxi/tripData/taxi_trips.csv
//
// For the experiment scripts it logs, per phase:
//
//	[PHASE] i/n start unix_ms=... rate=...
//	[PHASE] i/n end unix_ms=... rate=... sent=... achieved=...
//
// "achieved" is the rate the producer really reached. If it is well below
// "rate", the producer (not the pipeline) was the bottleneck, and the
// scripts mark that phase as not valid.
package main

import (
	"bufio"
	"flag"
	"log"
	"os"
	"strings"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/batchExperiments/benchkit"
	kk "github.com/CS-551/HoloStream/kafka"
)

type record = tuple.Tuple3[int64, int64, string]

const tick = 10 * time.Millisecond

func main() {
	topic := flag.String("topic", "bench", "Kafka topic")
	phasesStr := flag.String("phases", "1000:30s", "rate:duration,... (records/s)")
	payload := flag.String("payload", "filler", "filler (a string of -size bytes) or file (lines of -file, looping)")
	size := flag.Int("size", 100, "filler payload size in bytes")
	file := flag.String("file", "", "text file whose lines are the payloads (-payload file); the first line (header) is skipped")
	flag.Parse()

	phases, err := benchkit.ParsePhases(*phasesStr)
	if err != nil {
		log.Fatalf("-phases: %v", err)
	}

	var lines []string
	switch *payload {
	case "filler":
		if *size < 0 {
			log.Fatal("-size cannot be negative")
		}
		lines = []string{strings.Repeat("x", *size)}
	case "file":
		lines = readLines(*file)
	default:
		log.Fatalf("-payload must be filler or file, got %q", *payload)
	}
	log.Printf("[WORKLOAD] topic %s, payload %s (%d distinct), phases %s",
		*topic, *payload, len(lines), *phasesStr)

	emitLoop := func(out collector.Collector) {
		var due float64
		var seq int64
		start := time.Now()
		tickNumber := 0

		for i, ph := range phases {
			phaseStart := time.Now()
			phaseSeq := seq
			log.Printf("[PHASE] %d/%d start unix_ms=%d rate=%.0f duration=%s",
				i+1, len(phases), phaseStart.UnixMilli(), ph.Rate, ph.Duration)
			for time.Since(phaseStart) < ph.Duration {
				tickNumber++
				due += ph.Rate * tick.Seconds()
				for float64(seq) < due {
					out.Emit(&record{
						V1: time.Now().UnixNano(),
						V2: seq,
						V3: lines[seq%int64(len(lines))],
					})
					seq++
				}
				// Deadlines relative to the start, so delays do not add up
				time.Sleep(time.Until(start.Add(time.Duration(tickNumber) * tick)))
			}
			el := time.Since(phaseStart).Seconds()
			log.Printf("[PHASE] %d/%d end unix_ms=%d rate=%.0f sent=%d achieved=%.0f",
				i+1, len(phases), time.Now().UnixMilli(), ph.Rate, seq-phaseSeq, float64(seq-phaseSeq)/el)
			// If the producer fell behind, do not carry its debt into the
			// next phase (that would be a burst at the new rate)
			due = float64(seq)
		}

		log.Printf("[WORKLOAD] finished records_emitted=%d elapsed=%s",
			seq, time.Since(start).Round(time.Millisecond))
	}

	p := kk.NewKafkaProducer[*record](
		*topic,
		0, // partition index
		1, // partition count
		kk.DefaultKafkaProducerConfig(),
		emitLoop,
	)
	p.Run()
}

// All lines of the file except the first (header)
func readLines(path string) []string {
	if path == "" {
		log.Fatal("-payload file needs -file")
	}
	f, err := os.Open(path)
	if err != nil {
		log.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	first := true
	for sc.Scan() {
		if first {
			first = false
			continue
		}
		// a Windows checkout has CRLF line endings: drop the \r too
		if l := strings.TrimRight(sc.Text(), "\r"); l != "" {
			lines = append(lines, l)
		}
	}
	if err := sc.Err(); err != nil {
		log.Fatalf("read %s: %v", path, err)
	}
	if len(lines) == 0 {
		log.Fatalf("%s has no data lines", path)
	}
	return lines
}
