package benchkit

import (
	"math"
	"testing"
	"time"
)

func TestParsePhases(t *testing.T) {
	ph, err := ParsePhases("20000:60s, 80000:1m30s")
	if err != nil {
		t.Fatal(err)
	}
	if len(ph) != 2 || ph[0].Rate != 20000 || ph[1].Duration != 90*time.Second {
		t.Fatalf("got %+v", ph)
	}
	for _, bad := range []string{"", "100", "0:10s", "100:0s", "x:10s", "100:abc"} {
		if _, err := ParsePhases(bad); err == nil {
			t.Errorf("ParsePhases(%q): want an error", bad)
		}
	}
}

func TestHistBucket(t *testing.T) {
	// Every latency lies inside its bucket [HistBase^i, HistBase^(i+1))
	for _, us := range []float64{1, 1.5, 37, 1000, 123456, 9.9e7} {
		i := HistBucket(us)
		lo, hi := math.Pow(HistBase, float64(i)), math.Pow(HistBase, float64(i+1))
		if us < lo*(1-1e-9) || us >= hi*(1+1e-9) {
			t.Errorf("HistBucket(%v) = %d: bucket [%v, %v)", us, i, lo, hi)
		}
	}
	if HistBucket(0) != 0 || HistBucket(-5) != 0 {
		t.Error("latencies below 1 us go to bucket 0")
	}
}
