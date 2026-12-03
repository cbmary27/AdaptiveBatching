package taxiPipeline

import (
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	kk "github.com/CS-551/HoloStream/kafka"
)

// Team 8: taxi benchmark pipeline (real work per record, no busy-wait).
//
// kafkaSource -> parse (mapper) -> clean (filter) -> tripMetrics (mapper) -> routeStats (stateful mapper) -> sink
//
// The producer (./producer) replays the NYC taxi trips CSV into Kafka, one
// line per record, at the rates given by its -phases flag.
//
// Environment variables:
//   HOLO_KAFKA_TOPIC          topic to read (set by the run script)
//   HOLO_PARSE_PARALLELISM    default 1
//   HOLO_CLEAN_PARALLELISM    default 1
//   HOLO_METRICS_PARALLELISM  default 1 (tripMetrics)
//   HOLO_STATS_PARALLELISM    default 2 (keyBy by route over 2 tasks)

// Record from Kafka: a raw CSV line
type Line = tuple.Tuple3[
	int64,  // V1: creation time at the producer (ns), for end-to-end latency
	int64,  // V2: sequence number
	string, // V3: CSV line
]

// Parsed trip (after parse)
type Trip = tuple.Tuple12[
	int64,   // V1: creation time (ns)
	string,  // V2: medallion
	string,  // V3: vendor ID
	int64,   // V4: pickup time (unix s)
	int64,   // V5: dropoff time (unix s)
	int64,   // V6: passenger count
	int64,   // V7: trip time (s)
	float64, // V8: trip distance (miles), -1 if the line could not be parsed
	float64, // V9: pickup longitude
	float64, // V10: pickup latitude
	float64, // V11: dropoff longitude
	float64, // V12: dropoff latitude
]

// Ride with its computed metrics (after tripMetrics): small, no strings
type Ride = tuple.Tuple7[
	int64,   // V1: creation time (ns)
	int64,   // V2: route ID (from the start and end grid cells)
	float64, // V3: straight-line distance (km)
	float64, // V4: average speed (km/h)
	float64, // V5: estimated fare (USD)
	int64,   // V6: passenger count
	int64,   // V7: hour of day of the pickup (UTC)
]

// Per-route running statistics (after routeStats)
type RouteStats = tuple.Tuple6[
	int64,   // V1: creation time (ns)
	int64,   // V2: route ID
	int64,   // V3: trips on this route so far
	float64, // V4: mean distance (km)
	float64, // V5: mean speed (km/h)
	float64, // V6: total fare (USD)
]

// State per route: count and sums
type routeState = tuple.Tuple4[
	int64,   // V1: count
	float64, // V2: sum of distances (km)
	float64, // V3: sum of speeds (km/h)
	float64, // V4: sum of fares (USD)
]

const timeLayout = "2006-01-02 15:04:05"

func TaxiDataflow() *dataflow.Dataflow {

	df := dataflow.NewDataflow()

	// Kafka source: raw CSV lines
	source := dataflow.NewKafkaSource[*Line](
		"kafkaSource",
		envStr("HOLO_KAFKA_TOPIC", "taxi"),
		kk.DefaultKafkaConsumerConfig(),
	)
	source.SetParallelism(1)
	dataflow.AddOperator(df, source)

	// Parse: split the CSV line and convert the fields
	parse := dataflow.NewMapper("parse", parseLine)
	parse.SetParallelism(envInt("HOLO_PARSE_PARALLELISM", 1))
	dataflow.AddOperator(df, parse)

	// Clean: drop trips that cannot be right
	clean := dataflow.NewFilter("clean", validTrip)
	clean.SetParallelism(envInt("HOLO_CLEAN_PARALLELISM", 1))
	dataflow.AddOperator(df, clean)

	// Trip metrics: grid cells, route, distance, speed, fare
	tripMetrics := dataflow.NewMapper("tripMetrics", computeTripMetrics)
	tripMetrics.SetParallelism(envInt("HOLO_METRICS_PARALLELISM", 1))
	dataflow.AddOperator(df, tripMetrics)

	// Route stats: running statistics per route, kept in the state backend
	routeKey := ka.NewKeyAssigner(func(r *Ride) int64 { return r.V2 })
	stats := dataflow.NewStatefulMapper(
		"routeStats",
		routeKey,
		updateRouteStats,
	)
	stats.SetParallelism(envInt("HOLO_STATS_PARALLELISM", 2))
	dataflow.AddOperator(df, stats)

	// Sink: end-to-end latency, logged once a second
	sink := dataflow.NewSink("sink", newLatencySink())
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	dataflow.Add1To1Stream(df, source, parse)
	dataflow.Add1To1Stream(df, parse, clean)
	dataflow.Add1To1Stream(df, clean, tripMetrics)
	dataflow.Add1To1Stream(df, tripMetrics, stats) // keyed by route ID
	dataflow.Add1To1Stream(df, stats, sink)

	return df
}

/******************************************************************************
	                            operator functions
******************************************************************************/

// medallion,hack_license,vendor_id,rate_code,store_and_fwd_flag,
// pickup_datetime,dropoff_datetime,passenger_count,trip_time_in_secs,
// trip_distance,pickup_longitude,pickup_latitude,dropoff_longitude,
// dropoff_latitude
func parseLine(in *Line) *Trip {
	out := &Trip{V1: in.V1, V8: -1} // V8 = -1 marks a line that failed to parse

	f := strings.Split(in.V3, ",")
	if len(f) != 14 {
		return out
	}

	pickup, err1 := time.Parse(timeLayout, f[5])
	dropoff, err2 := time.Parse(timeLayout, f[6])
	passengers, err3 := strconv.ParseInt(f[7], 10, 64)
	tripSecs, err4 := strconv.ParseInt(f[8], 10, 64)
	distance, err5 := strconv.ParseFloat(f[9], 64)
	pLon, err6 := strconv.ParseFloat(f[10], 64)
	pLat, err7 := strconv.ParseFloat(f[11], 64)
	dLon, err8 := strconv.ParseFloat(f[12], 64)
	dLat, err9 := strconv.ParseFloat(f[13], 64)
	for _, err := range []error{err1, err2, err3, err4, err5, err6, err7, err8, err9} {
		if err != nil {
			return out
		}
	}

	out.V2, out.V3 = f[0], f[2]
	out.V4, out.V5 = pickup.Unix(), dropoff.Unix()
	out.V6, out.V7, out.V8 = passengers, tripSecs, distance
	out.V9, out.V10, out.V11, out.V12 = pLon, pLat, dLon, dLat
	return out
}

func validTrip(t *Trip) bool {
	if t.V8 <= 0 || t.V8 > 100 { // unparsed (-1), zero or absurd distance
		return false
	}
	if t.V7 <= 0 || t.V7 > 4*3600 || t.V5 <= t.V4 { // duration
		return false
	}
	if t.V6 < 1 || t.V6 > 6 { // passengers
		return false
	}
	if mph := t.V8 / (float64(t.V7) / 3600); mph > 100 { // impossible speed
		return false
	}
	_, okStart := cellID(t.V9, t.V10)
	_, okEnd := cellID(t.V11, t.V12)
	return okStart && okEnd // both ends inside the 300 x 300 grid
}

func computeTripMetrics(t *Trip) *Ride {
	start, _ := cellID(t.V9, t.V10) // inside the grid: checked by clean
	end, _ := cellID(t.V11, t.V12)

	km := haversineKm(t.V10, t.V9, t.V12, t.V11)
	hours := float64(t.V7) / 3600
	speed := 0.0
	if hours > 0 {
		speed = km / hours
	}
	// 2013 NYC metered fare: $2.50 start, $2.50 per mile, $0.50 per minute
	// in slow traffic (approximated here as half of the trip time)
	fare := 2.5 + 2.5*t.V8 + 0.5*(float64(t.V7)/60)/2

	return &Ride{
		V1: t.V1,
		V2: 90600*start + end, // route ID, as in the taxi query (DEBS 2015)
		V3: km,
		V4: speed,
		V5: fare,
		V6: t.V6,
		V7: int64(time.Unix(t.V4, 0).UTC().Hour()),
	}
}

func updateRouteStats(r *Ride, state *stateType.ValueState[*routeState]) *RouteStats {
	s, ok := state.Get()
	if !ok {
		s = &routeState{}
	}
	s.V1++
	s.V2 += r.V3
	s.V3 += r.V4
	s.V4 += r.V5
	state.Set(s)

	n := float64(s.V1)
	return &RouteStats{
		V1: r.V1,
		V2: r.V2,
		V3: s.V1,
		V4: s.V2 / n,
		V5: s.V3 / n,
		V6: s.V4,
	}
}

/******************************************************************************
	                                 geo helpers
******************************************************************************/

// Grid cell of a point, and whether it is inside the area of interest.
// Same grid as the taxi query (query/taxi/query/utils.go, GetCellID):
// 500 m x 500 m cells, 300 x 300 cells from cell 1.1 in Barryville
func cellID(lon, lat float64) (int64, bool) {
	const (
		lat0     = 41.474937
		lon0     = -74.913585
		deltaLat = 0.004489
		deltaLon = 0.005986
		maxIndex = 300
	)
	east := int64(math.Floor((lon-lon0)/deltaLon)) + 1
	south := int64(math.Floor((lat0-lat)/deltaLat)) + 1
	if east < 1 || east > maxIndex || south < 1 || south > maxIndex {
		return 0, false
	}
	return south*(maxIndex+1) + east, true
}

// Great-circle distance in km
func haversineKm(lat1, lon1, lat2, lon2 float64) float64 {
	const earthKm = 6371.0
	rad := math.Pi / 180
	dLat := (lat2 - lat1) * rad
	dLon := (lon2 - lon1) * rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * earthKm * math.Asin(math.Sqrt(a))
}
