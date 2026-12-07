package joinPipeline

import (
	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	kk "github.com/CS-551/HoloStream/kafka"
	"log"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// Raw CSV projection with producer timestamp and replay ID.
type Record = tuple.Tuple3[int64, int64, string]

// Parsed trip: timestamp, ID, pickup, dropoff, passengers, seconds, miles.
type Trip = tuple.Tuple7[int64, int64, int64, int64, int64, int64, float64]

// Parsed location: timestamp, ID, pickup lon/lat, dropoff lon/lat.
type Location = tuple.Tuple6[int64, int64, float64, float64, float64, float64]
type Joined = tuple.Tuple12[int64, int64, int64, int64, int64, int64, float64, float64, float64, float64, float64, int64]
type Result = tuple.Tuple9[int64, int64, int64, float64, float64, float64, int64, int64, int64]
type TripState = stateType.ValueState[*Trip]
type LocationState = stateType.ValueState[*Location]

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func parallel(key string, fallback int) int {
	n, e := strconv.Atoi(env(key, strconv.Itoa(fallback)))
	if e != nil || n < 1 {
		log.Fatalf("invalid %s", key)
	}
	return n
}

// Each ID occurs once per stream. Keep the first record until its counterpart
// arrives. Retain both records afterward to suppress duplicate inputs.
func onTrip(r *Trip, trips *TripState, locations *LocationState, out collector.Collector) {
	if _, exists := trips.Get(); exists {
		return
	}
	trips.Set(r)
	if p, exists := locations.Get(); exists {
		emitMatch(r, p, out)
	}
}
func onLocation(r *Location, trips *TripState, locations *LocationState, out collector.Collector) {
	if _, exists := locations.Get(); exists {
		return
	}
	locations.Set(r)
	if t, exists := trips.Get(); exists {
		emitMatch(t, r, out)
	}
}
func emitMatch(t *Trip, p *Location, out collector.Collector) {
	out.Emit(&Joined{V1: min(t.V1, p.V1), V2: t.V2, V3: t.V3, V4: t.V4, V5: t.V5, V6: t.V6, V7: t.V7, V8: p.V3, V9: p.V4, V10: p.V5, V11: p.V6, V12: max(t.V1, p.V1)})
}
func parseTrip(r *Record) *Trip {
	t := &Trip{V1: r.V1, V2: r.V2, V7: -1}
	f := strings.Split(r.V3, ",")
	if len(f) != 5 {
		return t
	}
	a, e1 := time.Parse("2006-01-02 15:04:05", f[0])
	b, e2 := time.Parse("2006-01-02 15:04:05", f[1])
	n, e3 := strconv.ParseInt(f[2], 10, 64)
	d, e4 := strconv.ParseInt(f[3], 10, 64)
	m, e5 := strconv.ParseFloat(f[4], 64)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil {
		return t
	}
	t.V3, t.V4, t.V5, t.V6, t.V7 = a.Unix(), b.Unix(), n, d, m
	return t
}
func parseLocation(r *Record) *Location {
	t := &Location{V1: r.V1, V2: r.V2}
	f := strings.Split(r.V3, ",")
	if len(f) != 4 {
		return t
	}
	a, e1 := strconv.ParseFloat(f[0], 64)
	b, e2 := strconv.ParseFloat(f[1], 64)
	c, e3 := strconv.ParseFloat(f[2], 64)
	d, e4 := strconv.ParseFloat(f[3], 64)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil {
		return t
	}
	t.V3, t.V4, t.V5, t.V6 = a, b, c, d
	return t
}
func validTrip(t *Trip) bool {
	return t.V7 > 0 && t.V7 <= 100 && t.V6 > 0 && t.V6 <= 14400 && t.V4 > t.V3 && t.V5 >= 1 && t.V5 <= 6 && t.V7/(float64(t.V6)/3600) <= 100
}
func validLocation(t *Location) bool {
	_, a := cellID(t.V3, t.V4)
	_, b := cellID(t.V5, t.V6)
	return a && b
}
func reconcile(j *Joined) *Result {
	a, _ := cellID(j.V8, j.V9)
	b, _ := cellID(j.V10, j.V11)
	km := haversineKm(j.V9, j.V8, j.V11, j.V10)
	return &Result{V1: j.V1, V2: j.V2, V3: 90600*a + b, V4: km, V5: km / (float64(j.V6) / 3600), V6: 2.5 + 2.5*j.V7 + 0.5*(float64(j.V6)/60)/2, V7: j.V5, V8: j.V12, V9: int64(time.Unix(j.V3, 0).UTC().Hour())}
}

func JoinDataflow() *dataflow.Dataflow {
	df := dataflow.NewDataflow()
	tc, pc := kk.DefaultKafkaConsumerConfig(), kk.DefaultKafkaConsumerConfig()
	tc.SetKey("group.id", env("HOLO_TRIP_TOPIC", "join-trips")+"-consumer")
	pc.SetKey("group.id", env("HOLO_LOCATION_TOPIC", "join-locations")+"-consumer")
	trips := dataflow.NewKafkaSource[*Record]("tripSource", env("HOLO_TRIP_TOPIC", "join-trips"), tc)
	locations := dataflow.NewKafkaSource[*Record]("locationSource", env("HOLO_LOCATION_TOPIC", "join-locations"), pc)
	trips.SetParallelism(1)
	locations.SetParallelism(1)
	dataflow.AddOperator(df, trips)
	dataflow.AddOperator(df, locations)
	tp := dataflow.NewMapper("parseTrips", parseTrip)
	tp.SetParallelism(parallel("HOLO_TRIP_PAR", 1))
	dataflow.AddOperator(df, tp)
	lp := dataflow.NewMapper("parseLocations", parseLocation)
	lp.SetParallelism(parallel("HOLO_LOCATION_PAR", 1))
	dataflow.AddOperator(df, lp)
	tf := dataflow.NewFilter("validateTrips", validTrip)
	tf.SetParallelism(parallel("HOLO_TRIP_PAR", 1))
	dataflow.AddOperator(df, tf)
	pf := dataflow.NewFilter("validateLocations", validLocation)
	pf.SetParallelism(parallel("HOLO_LOCATION_PAR", 1))
	dataflow.AddOperator(df, pf)
	key := func(r *Trip) int64 { return r.V2 }
	locationKey := func(r *Location) int64 { return r.V2 }
	join := dataflow.NewJoin[*Joined]("join", tf, ka.NewKeyAssigner(key), onTrip, pf, ka.NewKeyAssigner(locationKey), onLocation)
	join.SetParallelism(parallel("HOLO_JOIN_PAR", 2))
	dataflow.AddOperator(df, join)
	rec := dataflow.NewMapper("reconcile", reconcile)
	rec.SetParallelism(parallel("HOLO_RECONCILE_PAR", 1))
	dataflow.AddOperator(df, rec)
	sink := dataflow.NewSink("sink", newSink())
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)
	dataflow.Add1To1Stream(df, trips, tp)
	dataflow.Add1To1Stream(df, tp, tf)
	dataflow.Add1To1Stream(df, locations, lp)
	dataflow.Add1To1Stream(df, lp, pf)
	dataflow.Add2To1Stream(df, tf, pf, join)
	dataflow.Add1To1Stream(df, join, rec)
	dataflow.Add1To1Stream(df, rec, sink)
	return df
}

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
