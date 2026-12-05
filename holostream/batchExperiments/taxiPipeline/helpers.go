package taxiPipeline

import (
<<<<<<< HEAD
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
=======
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Team 8: env knobs, the rate phases (shared with the producer) and the
// latency sink. Same sink output as the kafka-map-filter pipeline, so the
// same scripts read both:
//
//	[SINK] unix_ms,count_in_window,total,p50_ms,p99_ms,max_ms
>>>>>>> origin/threshold-backchannel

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

<<<<<<< HEAD
// Phase of the producer's workload: a rate (records/s) for a duration.
// Team 8: shared with every benchmark, see batchExperiments/benchkit
type Phase = benchkit.Phase

// ParsePhases reads "rate:duration,rate:duration,...", e.g.
// "20000:60s,80000:30s,10000:60s"
func ParsePhases(s string) ([]Phase, error) { return benchkit.ParsePhases(s) }
=======
// Phase of the producer's workload: a rate (records/s) for a duration
type Phase struct {
	Rate     float64
	Duration time.Duration
}

// ParsePhases reads "rate:duration,rate:duration,...", e.g.
// "20000:60s,80000:30s,10000:60s"
func ParsePhases(s string) ([]Phase, error) {
	var phases []Phase
	for _, part := range strings.Split(s, ",") {
		rateStr, durStr, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok {
			return nil, fmt.Errorf("phase %q: want rate:duration", part)
		}
		rate, err := strconv.ParseFloat(rateStr, 64)
		if err != nil || rate <= 0 {
			return nil, fmt.Errorf("phase %q: bad rate", part)
		}
		dur, err := time.ParseDuration(durStr)
		if err != nil || dur <= 0 {
			return nil, fmt.Errorf("phase %q: bad duration", part)
		}
		phases = append(phases, Phase{Rate: rate, Duration: dur})
	}
	if len(phases) == 0 {
		return nil, fmt.Errorf("no phases in %q", s)
	}
	return phases, nil
}
>>>>>>> origin/threshold-backchannel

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
<<<<<<< HEAD
	lat := benchkit.NewLatencySink()
=======
	var lat []int64
	var total int64
	last := time.Now()
>>>>>>> origin/threshold-backchannel

	lastCount := make(map[int64]int64) // route ID -> last trip count seen
	var violations, checksum int64
	lastCheck := time.Now()

	return func(in *RouteStats) {
<<<<<<< HEAD
		lat.Observe(in.V1)
=======
		lat = append(lat, time.Now().UnixNano()-in.V1)
		total++
>>>>>>> origin/threshold-backchannel

		if want := lastCount[in.V2] + 1; in.V3 != want {
			violations++
			if violations <= 10 {
				log.Printf("[CHECK] route %d: expected count %d, got %d\n", in.V2, want, in.V3)
			}
		}
		lastCount[in.V2] = in.V3
		checksum += in.V3

<<<<<<< HEAD
		if time.Since(lastCheck) >= 10*time.Second {
			log.Printf("[CHECK] records %d, routes %d, violations %d, checksum %d\n",
				lat.Total(), len(lastCount), violations, checksum)
=======
		if time.Since(last) >= time.Second {
			logSinkLatency(lat, total)
			lat = lat[:0]
			last = time.Now()
		}
		if time.Since(lastCheck) >= 10*time.Second {
			log.Printf("[CHECK] records %d, routes %d, violations %d, checksum %d\n",
				total, len(lastCount), violations, checksum)
>>>>>>> origin/threshold-backchannel
			lastCheck = time.Now()
		}
	}
}
<<<<<<< HEAD
=======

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
>>>>>>> origin/threshold-backchannel
