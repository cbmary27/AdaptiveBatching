package taxiPipeline

import (
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/CS-551/HoloStream/batchExperiments/benchkit"
)

// Team 8: env knobs, the rate phases (shared with the producer) and the
// latency sink. The latency log comes from benchkit.LatencySink, the same as
// every other benchmark pipeline, so the same scripts read all of them:
//
//	[SINK] unix_ms,count_in_window,total,p50_ms,p99_ms,max_ms
//	[SINKHIST] unix_ms bucket:count,...

func envStr(key, def string) string {
	if s := os.Getenv(key); s != "" {
		return s
	}
	return def
}

func envInt(key string, def int) int {
	if s := os.Getenv(key); s != "" {
		if v, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return v
		}
		log.Fatalf("bad int in %s=%q", key, s)
	}
	return def
}

// Phase of the producer's workload: a rate (records/s) for a duration.
// Team 8: shared with every benchmark, see batchExperiments/benchkit
type Phase = benchkit.Phase

// ParsePhases reads "rate:duration,rate:duration,...", e.g.
// "20000:60s,80000:30s,10000:60s"
func ParsePhases(s string) ([]Phase, error) { return benchkit.ParsePhases(s) }

// Sink that logs end-to-end latency (now - creation time in V1) once a
// second. The sink has parallelism 1, so the closure state needs no lock
//
// Team 8: it also checks the records. Per route, the trip count (V3) must go
// up by exactly 1 from one record to the next: a jump means records were
// lost, a repeat or a step back means a duplicate or reordering. Every 10 s:
//
//	[CHECK] records N, routes R, violations V, checksum C
//
// where C is the sum of all trip counts received (does not depend on how the
// routes interleave, so it can be compared with the value expected from the
// input). The first 10 violations are logged one by one
func newLatencySink() func(in *RouteStats) {
	lat := benchkit.NewLatencySink()

	lastCount := make(map[int64]int64) // route ID -> last trip count seen
	var violations, checksum int64
	lastCheck := time.Now()

	return func(in *RouteStats) {
		lat.Observe(in.V1)

		if want := lastCount[in.V2] + 1; in.V3 != want {
			violations++
			if violations <= 10 {
				log.Printf("[CHECK] route %d: expected count %d, got %d\n", in.V2, want, in.V3)
			}
		}
		lastCount[in.V2] = in.V3
		checksum += in.V3

		if time.Since(lastCheck) >= 10*time.Second {
			log.Printf("[CHECK] records %d, routes %d, violations %d, checksum %d\n",
				lat.Total(), len(lastCount), violations, checksum)
			lastCheck = time.Now()
		}
	}
}
