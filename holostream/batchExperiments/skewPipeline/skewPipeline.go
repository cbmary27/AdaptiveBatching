package skewPipeline

import (
	"log"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Team 8: skewed keyBy benchmark: sensor monitoring (real work per record,
// no busy-wait).
//
// kafkaSource -> parse (flatmap, x2) -> keyBy device -> aggregate (stateful mapper, x3) -> sink
//
// The producer (./producer) generates sensor readings, one CSV line per
// record. In each phase a share of the readings can come from one hot device
// (a faulty sensor flooding the system): all of them go to the aggregate task
// that owns that device, so one keyBy channel of every parse task carries most
// of the traffic. Moving the hot device between phases moves the hot channel.
//
// Channels with the defaults (parse 2, aggregate 3): kafkaSource -> parse 2
// (round robin), parse -> aggregate 2 x 3 = 6 (keyBy, each with its own batch
// size), aggregate -> sink 3 (round robin)
//
// Environment variables:
//   HOLO_KAFKA_TOPIC         topic to read (set by the run script)
//   HOLO_PARSE_PARALLELISM   default 2
//   HOLO_AGG_PARALLELISM     default 3 (keyBy by device)

// Record from Kafka: a raw CSV line
// deviceId,timestamp_ms,temperature_F,humidity_pct,pressure_hPa,battery_V
type Line = tuple.Tuple3[
	int64,  // V1: creation time at the producer (ns), for end-to-end latency
	int64,  // V2: sequence number
	string, // V3: CSV line
]

// Valid reading in SI units (after parse)
type Reading = tuple.Tuple8[
	int64,   // V1: creation time (ns)
	int64,   // V2: device ID (the key)
	int64,   // V3: reading time (unix ms)
	float64, // V4: temperature (°C)
	float64, // V5: relative humidity (%)
	float64, // V6: pressure (kPa)
	float64, // V7: battery (V)
	float64, // V8: dew point (°C)
]

// Per-device statistics after this reading (after aggregate)
type Stats = tuple.Tuple8[
	int64,   // V1: creation time (ns)
	int64,   // V2: device ID
	int64,   // V3: readings of this device so far
	float64, // V4: mean temperature (°C)
	float64, // V5: mean humidity (%)
	float64, // V6: mean pressure (kPa)
	float64, // V7: mean dew point (°C)
	int64,   // V8: anomaly bits (1 temperature, 2 humidity, 4 pressure, 8 dew point), 0 = normal
]

// State per device: count, and mean and M2 (Welford) of each scored value
type devState = tuple.Tuple9[
	int64,   // V1: count
	float64, // V2: mean temperature
	float64, // V3: M2 temperature
	float64, // V4: mean humidity
	float64, // V5: M2 humidity
	float64, // V6: mean pressure
	float64, // V7: M2 pressure
	float64, // V8: mean dew point
	float64, // V9: M2 dew point
]

const (
	zLimit  = 3.0 // |z| above this is an anomaly
	zWarmup = 30  // readings of a device before it is scored
)

func SkewDataflow() *dataflow.Dataflow {

	df := dataflow.NewDataflow()

	// Kafka source: raw CSV lines
	source := dataflow.NewKafkaSource[*Line](
		"kafkaSource",
		envStr("HOLO_KAFKA_TOPIC", "skew"),
		kk.DefaultKafkaConsumerConfig(),
	)
	source.SetParallelism(1)
	dataflow.AddOperator(df, source)

	// Parse: split the line, check ranges, convert units, dew point.
	// Impossible readings are dropped
	parse := dataflow.NewFlatmap[*Line, *Reading]("parse", parseReading)
	parse.SetParallelism(envInt("HOLO_PARSE_PARALLELISM", 2))
	dataflow.AddOperator(df, parse)

	// Aggregate: per-device running statistics and anomaly score, kept in
	// the state backend
	deviceKey := ka.NewKeyAssigner(func(r *Reading) int64 { return r.V2 })
	agg := dataflow.NewStatefulMapper(
		"aggregate",
		deviceKey,
		updateDevice,
	)
	agg.SetParallelism(envInt("HOLO_AGG_PARALLELISM", 3))
	dataflow.AddOperator(df, agg)

	// Sink: end-to-end latency, logged once a second
	sink := dataflow.NewSink("sink", newLatencySink())
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	dataflow.Add1To1Stream(df, source, parse)
	dataflow.Add1To1Stream(df, parse, agg) // keyed by device ID
	dataflow.Add1To1Stream(df, agg, sink)

	return df
}

/******************************************************************************
	                            operator functions
******************************************************************************/

func parseReading(in *Line, out collector.Collector) {
	f := strings.Split(in.V3, ",")
	if len(f) != 6 {
		return
	}
	device, err1 := strconv.ParseInt(f[0], 10, 64)
	tsMs, err2 := strconv.ParseInt(f[1], 10, 64)
	tempF, err3 := strconv.ParseFloat(f[2], 64)
	humidity, err4 := strconv.ParseFloat(f[3], 64)
	hPa, err5 := strconv.ParseFloat(f[4], 64)
	battery, err6 := strconv.ParseFloat(f[5], 64)
	for _, err := range []error{err1, err2, err3, err4, err5, err6} {
		if err != nil {
			return
		}
	}

	// Ranges a real sensor can report
	if device < 0 || tsMs <= 0 ||
		tempF < -40 || tempF > 140 ||
		humidity <= 0 || humidity > 100 ||
		hPa < 870 || hPa > 1085 ||
		battery < 2.5 || battery > 4.3 {
		return
	}

	tempC := (tempF - 32) * 5 / 9
	out.Emit(&Reading{
		V1: in.V1,
		V2: device,
		V3: tsMs,
		V4: tempC,
		V5: humidity,
		V6: hPa / 10,
		V7: battery,
		V8: dewPoint(tempC, humidity),
	})
}

// Readings handled by this worker's aggregate task (one task per worker in
// the run script), logged every 10 s:
//
//	[AGG] records N (+d in 10s), anomalies A
//
// so a run shows how the keyBy split the load across the tasks
var (
	aggRecords   atomic.Int64
	aggAnomalies atomic.Int64
	aggLogOnce   sync.Once
	aggWork      = envInt("HOLO_AGG_WORK", 0)
)

func updateDevice(r *Reading, state *stateType.ValueState[*devState]) *Stats {
	aggLogOnce.Do(startAggLog)

	if aggWork > 0 {
		x := r.V4
		for i := 0; i < aggWork; i++ {
			x = math.Sqrt(x*x + 1) // real CPU work the compiler can't skip
		}
		r.V7 += x * 0 // use x so it isn't optimized away
	}

	s, ok := state.Get()
	if !ok {
		s = &devState{}
	}

	xs := [4]float64{r.V4, r.V5, r.V6, r.V8}
	means := [4]*float64{&s.V2, &s.V4, &s.V6, &s.V8}
	m2s := [4]*float64{&s.V3, &s.V5, &s.V7, &s.V9}

	// Score against the device's history before this reading, so a spike
	// does not hide itself
	var bits int64
	if s.V1 >= zWarmup {
		for i, x := range xs {
			sd := math.Sqrt(*m2s[i] / float64(s.V1-1))
			if sd > 0 && math.Abs(x-*means[i]) > zLimit*sd {
				bits |= 1 << i
			}
		}
	}

	// Welford update
	s.V1++
	n := float64(s.V1)
	for i, x := range xs {
		d := x - *means[i]
		*means[i] += d / n
		*m2s[i] += d * (x - *means[i])
	}
	state.Set(s)

	aggRecords.Add(1)
	if bits != 0 {
		aggAnomalies.Add(1)
	}

	return &Stats{
		V1: r.V1,
		V2: r.V2,
		V3: s.V1,
		V4: s.V2,
		V5: s.V4,
		V6: s.V6,
		V7: s.V8,
		V8: bits,
	}
}

func startAggLog() {
	go func() {
		var prev int64
		for {
			time.Sleep(10 * time.Second)
			n := aggRecords.Load()
			log.Printf("[AGG] records %d (+%d in 10s), anomalies %d\n", n, n-prev, aggAnomalies.Load())
			prev = n
		}
	}()
}

/******************************************************************************
	                                   helpers
******************************************************************************/

// Dew point (°C) from temperature (°C) and relative humidity (%), Magnus
// formula
func dewPoint(tempC, humidity float64) float64 {
	const a, b = 17.62, 243.12
	g := math.Log(humidity/100) + a*tempC/(b+tempC)
	return b * g / (a - g)
}
