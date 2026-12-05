package joinPipeline

import (
	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	kk "github.com/CS-551/HoloStream/kafka"
	"log"
	"os"
	"strconv"
	"time"
)

// Input fields: creation ns, trip ID, distance in tenths of a mile (trip)
// or paid cents (payment), duration seconds (trip) or payment method (payment).
type Record = tuple.Tuple4[int64, int64, int64, int64]

// Joined: oldest creation ns, ID, expected cents, paid cents, newer creation ns, join completion ns.
type Joined = tuple.Tuple6[int64, int64, int64, int64, int64, int64]

// Reconciled: same fields plus difference in cents.
type Result = tuple.Tuple7[int64, int64, int64, int64, int64, int64, int64]
type State = stateType.ValueState[*Record]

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
func onTrip(r *Record, trips, payments *State, out collector.Collector) {
	if _, exists := trips.Get(); exists {
		return
	}
	trips.Set(r)
	if p, exists := payments.Get(); exists {
		emitMatch(r, p, out)
	}
}
func onPayment(r *Record, trips, payments *State, out collector.Collector) {
	if _, exists := payments.Get(); exists {
		return
	}
	payments.Set(r)
	if t, exists := trips.Get(); exists {
		emitMatch(t, r, out)
	}
}
func Fare(distance, duration int64) int64 { return 250 + 25*distance + duration*50/60 }
func emitMatch(t, p *Record, out collector.Collector) {
	out.Emit(&Joined{V1: min(t.V1, p.V1), V2: t.V2, V3: Fare(t.V3, t.V4), V4: p.V3, V5: max(t.V1, p.V1), V6: time.Now().UnixNano()})
}
func reconcile(j *Joined) *Result {
	return &Result{V1: j.V1, V2: j.V2, V3: j.V3, V4: j.V4, V5: j.V5, V6: j.V6, V7: j.V4 - j.V3}
}
func validTrip(r *Record) bool {
	return r.V2 >= 0 && r.V3 > 0 && r.V3 <= 1000 && r.V4 > 0 && r.V4 <= 14400
}
func validPayment(r *Record) bool {
	return r.V2 >= 0 && r.V3 > 0 && r.V3 <= 100000 && r.V4 >= 1 && r.V4 <= 3
}

func JoinDataflow() *dataflow.Dataflow {
	df := dataflow.NewDataflow()
	tc, pc := kk.DefaultKafkaConsumerConfig(), kk.DefaultKafkaConsumerConfig()
	tc.SetKey("group.id", env("HOLO_TRIP_TOPIC", "join-trips")+"-consumer")
	pc.SetKey("group.id", env("HOLO_PAYMENT_TOPIC", "join-payments")+"-consumer")
	trips := dataflow.NewKafkaSource[*Record]("tripSource", env("HOLO_TRIP_TOPIC", "join-trips"), tc)
	payments := dataflow.NewKafkaSource[*Record]("paymentSource", env("HOLO_PAYMENT_TOPIC", "join-payments"), pc)
	trips.SetParallelism(1)
	payments.SetParallelism(1)
	dataflow.AddOperator(df, trips)
	dataflow.AddOperator(df, payments)
	tf := dataflow.NewFilter("validateTrips", validTrip)
	tf.SetParallelism(parallel("HOLO_TRIP_PAR", 1))
	dataflow.AddOperator(df, tf)
	pf := dataflow.NewFilter("validatePayments", validPayment)
	pf.SetParallelism(parallel("HOLO_PAYMENT_PAR", 1))
	dataflow.AddOperator(df, pf)
	key := func(r *Record) int64 { return r.V2 }
	join := dataflow.NewJoin[*Joined]("join", tf, ka.NewKeyAssigner(key), onTrip, pf, ka.NewKeyAssigner(key), onPayment)
	join.SetParallelism(parallel("HOLO_JOIN_PAR", 2))
	dataflow.AddOperator(df, join)
	rec := dataflow.NewMapper("reconcile", reconcile)
	rec.SetParallelism(parallel("HOLO_RECONCILE_PAR", 1))
	dataflow.AddOperator(df, rec)
	sink := dataflow.NewSink("sink", newSink())
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)
	dataflow.Add1To1Stream(df, trips, tf)
	dataflow.Add1To1Stream(df, payments, pf)
	dataflow.Add2To1Stream(df, tf, pf, join)
	dataflow.Add1To1Stream(df, join, rec)
	dataflow.Add1To1Stream(df, rec, sink)
	return df
}
