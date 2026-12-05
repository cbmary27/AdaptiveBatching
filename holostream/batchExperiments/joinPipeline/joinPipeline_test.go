package joinPipeline

import (
	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"testing"
)

type capture struct {
	collector.Collector
	records []*Joined
}

func (c *capture) Emit(t tuple.Tuple) { c.records = append(c.records, t.(*Joined)) }
func TestMatchBothOrders(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		ts, ps := &stateType.ValueState[*Record]{StateTypeBase: &stateType.StateTypeBase[*Record]{}}, &stateType.ValueState[*Record]{StateTypeBase: &stateType.StateTypeBase[*Record]{}}
		d, s := TripValues(105)
		tr := &Record{V1: 100, V2: 105, V3: d, V4: s}
		pay := &Record{V1: 200, V2: 105, V3: PaymentValue(105), V4: 1}
		c := &capture{}
		if reverse {
			onPayment(pay, ts, ps, c)
		} else {
			onTrip(tr, ts, ps, c)
		}
		if len(c.records) != 0 {
			t.Fatal("premature match")
		}
		if reverse {
			onTrip(tr, ts, ps, c)
		} else {
			onPayment(pay, ts, ps, c)
		}
		onTrip(tr, ts, ps, c)
		onPayment(pay, ts, ps, c)
		if len(c.records) != 1 {
			t.Fatalf("want one match, got %d", len(c.records))
		}
		r := reconcile(c.records[0])
		if r.V1 != 100 || r.V5 != 200 || r.V2 != 105 || r.V7 != 105 {
			t.Fatalf("bad match: %+v", r)
		}
	}
}
