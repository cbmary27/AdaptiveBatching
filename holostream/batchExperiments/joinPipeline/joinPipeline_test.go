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
	tr := parseTrip(&Record{V1: 100, V2: 1, V3: "2013-01-01 00:00:09,2013-01-01 00:00:36,1,26,0.1"})
	loc := parseLocation(&Record{V1: 200, V2: 1, V3: "-73.99221,40.725124,-73.991646,40.726658"})
	if !validTrip(tr) || !validLocation(loc) {
		t.Fatal("valid dataset row rejected")
	}
	for _, reverse := range []bool{false, true} {
		ts := &TripState{StateTypeBase: &stateType.StateTypeBase[*Trip]{}}
		ls := &LocationState{StateTypeBase: &stateType.StateTypeBase[*Location]{}}
		c := &capture{}
		if reverse {
			onLocation(loc, ts, ls, c)
		} else {
			onTrip(tr, ts, ls, c)
		}
		if len(c.records) != 0 {
			t.Fatal("premature match")
		}
		if reverse {
			onTrip(tr, ts, ls, c)
		} else {
			onLocation(loc, ts, ls, c)
		}
		onTrip(tr, ts, ls, c)
		onLocation(loc, ts, ls, c)
		if len(c.records) != 1 {
			t.Fatal("expected one match")
		}
		r := reconcile(c.records[0])
		if r.V1 != 100 || r.V8 != 200 || r.V2 != 1 || r.V4 <= 0 || r.V6 <= 0 {
			t.Fatal(r)
		}
	}
}
