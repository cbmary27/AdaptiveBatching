// Package benchkit holds the pieces every Team 8 benchmark pipeline shares, so
// the experiment scripts (scripts/experiments/) can read all of them the same
// way:
//
//   - LatencySink: the end-to-end latency log of a sink (this file)
//   - ParsePhases: the producer's load phases "rate:duration,..." (phases.go)
//
// Every benchmark record carries its creation time at the producer (ns) in V1,
// so a sink measures end-to-end latency as now - V1. Producer and sink must
// run on the same machine (one clock) for that to be exact; the multi-node
// experiment runs place them both on node0.
package benchkit

import (
	"fmt"
	"log"
	"math"
	"sort"
	"strings"
	"time"
)

// HistBase is the width of one latency histogram bucket: bucket i holds the
// latencies in [HistBase^i, HistBase^(i+1)) microseconds, so every bucket is
// 2% wide. Merging the buckets of any time window gives that window's
// percentiles within 2%, which per-second p99 values cannot (an average of
// per-second p99s is not the p99 of the window).
const HistBase = 1.02

// HistBucket returns the bucket index of a latency in microseconds
func HistBucket(us float64) int {
	if us < 1 {
		return 0
	}
	return int(math.Log(us) / math.Log(HistBase))
}

// LatencySink records end-to-end latencies at a sink and logs two lines about
// once a second (when records arrive):
//
//	[SINK] unix_ms,count_in_window,total,p50_ms,p99_ms,max_ms
//	[SINKHIST] unix_ms bucket:count,bucket:count,...
//
// The [SINK] line is the format the earlier scripts (run_kmf.sh, run_taxi.sh,
// plot_kmf.py) read. [SINKHIST] is the same second as a sparse histogram (see
// HistBase); scripts/experiments/analyze.py merges these to get exact window
// percentiles.
//
// Not safe for concurrent use: give each sink task its own LatencySink (the
// benchmark sinks have parallelism 1).
type LatencySink struct {
	lat   []int64 // latencies of the current window (ns)
	total int64
	last  time.Time
}

func NewLatencySink() *LatencySink {
	return &LatencySink{last: time.Now()}
}

// Observe records one record created at createdNs (unix ns)
func (s *LatencySink) Observe(createdNs int64) {
	s.lat = append(s.lat, time.Now().UnixNano()-createdNs)
	s.total++
	if time.Since(s.last) >= time.Second {
		s.flush()
	}
}

// Total is the number of records seen so far
func (s *LatencySink) Total() int64 { return s.total }

func (s *LatencySink) flush() {
	now := time.Now()
	s.last = now
	if len(s.lat) == 0 {
		return
	}
	lat := s.lat
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	q := func(p float64) float64 {
		return float64(lat[int(p*float64(len(lat)-1))]) / 1e6
	}
	log.Printf("[SINK] %d,%d,%d,%.2f,%.2f,%.2f\n",
		now.UnixMilli(), len(lat), s.total, q(0.50), q(0.99), q(1.0))

	// Sorted latencies -> runs of equal buckets
	var b strings.Builder
	cur, n := -1, 0
	for _, ns := range lat {
		k := HistBucket(float64(ns) / 1e3)
		if k != cur {
			if n > 0 {
				fmt.Fprintf(&b, "%d:%d,", cur, n)
			}
			cur, n = k, 0
		}
		n++
	}
	fmt.Fprintf(&b, "%d:%d", cur, n)
	log.Printf("[SINKHIST] %d %s\n", now.UnixMilli(), b.String())

	s.lat = s.lat[:0]
}
