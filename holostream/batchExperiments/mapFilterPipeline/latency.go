package mapFilterPipeline

import (
	"time"

	"github.com/CS-551/HoloStream/batchExperiments/benchkit"
)

// Busy-wait: simulates CPU work per record (Sleep is far too coarse)
func spin(d time.Duration) {
	end := time.Now().Add(d)
	for time.Now().Before(end) {
	}
}

// Sink that logs end-to-end latency (now - creation time in V1) once a second,
// with the latency log shared by every benchmark (batchExperiments/benchkit):
//
//	[SINK] unix_ms,count_in_window,total,p50_ms,p99_ms,max_ms
//	[SINKHIST] unix_ms bucket:count,...
//
// The sink has parallelism 1, so the closure state needs no lock.
func newLatencySink() func(in *Record) {
	lat := benchkit.NewLatencySink()
	return func(in *Record) {
		lat.Observe(in.V1)
	}
}
