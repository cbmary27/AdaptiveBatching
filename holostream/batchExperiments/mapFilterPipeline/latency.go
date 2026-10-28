package mapFilterPipeline

import (
	"log"
	"sort"
	"time"
)

// Busy-wait: simulates CPU work per record (Sleep is far too coarse)
func spin(d time.Duration) {
	end := time.Now().Add(d)
	for time.Now().Before(end) {
	}
}

// Sink that logs end-to-end latency (now - creation time in V1) once a second:
//
//	[SINK] unix_ms,count_in_window,total,p50_ms,p99_ms,max_ms
//
// The sink has parallelism 1, so the closure state needs no lock.
func newLatencySink() func(in *Record) {
	var lat []int64
	var total int64
	last := time.Now()

	return func(in *Record) {
		lat = append(lat, time.Now().UnixNano()-in.V1)
		total++
		if time.Since(last) >= time.Second {
			logSinkLatency(lat, total)
			lat = lat[:0]
			last = time.Now()
		}
	}
}

func logSinkLatency(lat []int64, total int64) {
	if len(lat) == 0 {
		return
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	q := func(p float64) float64 {
		return float64(lat[int(p*float64(len(lat)-1))]) / 1e6
	}
	log.Printf("[SINK] %d,%d,%d,%.2f,%.2f,%.2f\n",
		time.Now().UnixMilli(), len(lat), total, q(0.50), q(0.99), q(1.0))
}
