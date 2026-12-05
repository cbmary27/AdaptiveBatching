package main

import (
	"flag"
	"log"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	skew "github.com/CS-551/HoloStream/batchExperiments/skewPipeline"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Team 8: Kafka producer for the skew pipeline. Generates sensor readings,
// one CSV line per record, at the rate of the current phase, spread evenly:
// the records due every 10 ms tick.
//
//   deviceId,timestamp_ms,temperature_F,humidity_pct,pressure_hPa,battery_V
//
// Every device has its own baseline (from its ID) plus noise. A few readings
// are spikes (anomalies for the aggregate) and a few are impossible (dropped
// by parse). In a phase with share@device, that share of the readings comes
// from the hot device, the rest from all devices uniformly.
//
//   ./bin/skewProducer -topic skew -devices 10000 \
//       -phases "5000:30s,60000:60s:0.8@7,60000:60s:0.8@12,60000:60s,5000:30s"

const (
	tick        = 10 * time.Millisecond
	spikeChance = 0.0005 // reading with a +40 °F temperature spike
	badChance   = 0.0005 // reading with humidity 150 % (dropped by parse)
)

// Baseline of one device
type baseline struct {
	tempF, humidity, hPa, battery float64
}

func main() {
	topic := flag.String("topic", "skew", "Kafka topic")
	devices := flag.Int64("devices", 10000, "number of devices (keys)")
	seed := flag.Uint64("seed", 1, "random seed")
	phasesStr := flag.String("phases", "10000:60s", "rate:duration[:share@device],... (records/s)")
	flag.Parse()

	phases, err := skew.ParsePhases(*phasesStr)
	if err != nil {
		log.Fatalf("-phases: %v", err)
	}
	if *devices <= 0 {
		log.Fatalf("-devices must be > 0")
	}
	for _, ph := range phases {
		if ph.HotShare > 0 && ph.HotDevice >= *devices {
			log.Fatalf("-phases: hot device %d not below -devices %d", ph.HotDevice, *devices)
		}
	}

	rnd := rand.New(rand.NewPCG(*seed, 0))
	base := make([]baseline, *devices)
	for i := range base {
		base[i] = baseline{
			tempF:    60 + 20*rnd.Float64(),
			humidity: 30 + 30*rnd.Float64(),
			hPa:      1000 + 25*rnd.Float64(),
			battery:  3.3 + 0.8*rnd.Float64(),
		}
	}
	log.Printf("[WORKLOAD] %d devices, phases %s", *devices, *phasesStr)

	emitLoop := func(out collector.Collector) {
		var due float64
		var seq int64
		start := time.Now()
		tickNumber := 0
		buf := make([]byte, 0, 64)

		for i, ph := range phases {
			phaseStart := time.Now()
			if ph.HotShare > 0 {
				log.Printf("[PHASE] %d/%d start: %.0f records/s for %s, %.0f%% from device %d",
					i+1, len(phases), ph.Rate, ph.Duration, 100*ph.HotShare, ph.HotDevice)
			} else {
				log.Printf("[PHASE] %d/%d start: %.0f records/s for %s, uniform",
					i+1, len(phases), ph.Rate, ph.Duration)
			}
			for time.Since(phaseStart) < ph.Duration {
				tickNumber++
				due += ph.Rate * tick.Seconds()
				for float64(seq) < due {
					device := rnd.Int64N(*devices)
					if ph.HotShare > 0 && rnd.Float64() < ph.HotShare {
						device = ph.HotDevice
					}
					now := time.Now()
					buf = reading(buf[:0], rnd, device, base[device], now.UnixMilli())
					out.Emit(&skew.Line{
						V1: now.UnixNano(),
						V2: seq,
						V3: string(buf),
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

	p := kk.NewKafkaProducer[*skew.Line](
		*topic,
		0, // partition index
		1, // partition count
		kk.DefaultKafkaProducerConfig(),
		emitLoop,
	)
	p.Run()
}

// One CSV reading of a device: its baseline plus noise, sometimes a spike or
// an impossible value
func reading(buf []byte, rnd *rand.Rand, device int64, b baseline, tsMs int64) []byte {
	tempF := b.tempF + 0.5*rnd.NormFloat64()
	humidity := b.humidity + 1.0*rnd.NormFloat64()
	hPa := b.hPa + 0.3*rnd.NormFloat64()
	battery := b.battery + 0.005*rnd.NormFloat64()

	switch r := rnd.Float64(); {
	case r < spikeChance:
		tempF += 40
	case r < spikeChance+badChance:
		humidity = 150
	}

	buf = strconv.AppendInt(buf, device, 10)
	buf = append(buf, ',')
	buf = strconv.AppendInt(buf, tsMs, 10)
	buf = append(buf, ',')
	buf = strconv.AppendFloat(buf, tempF, 'f', 2, 64)
	buf = append(buf, ',')
	buf = strconv.AppendFloat(buf, humidity, 'f', 2, 64)
	buf = append(buf, ',')
	buf = strconv.AppendFloat(buf, hPa, 'f', 2, 64)
	buf = append(buf, ',')
	buf = strconv.AppendFloat(buf, battery, 'f', 3, 64)
	return buf
}
