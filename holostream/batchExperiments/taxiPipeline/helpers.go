package taxiPipeline

import (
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

// Sink that logs end-to-end latency (now - creation time in V1) once a
// second. The sink has parallelism 1, so the closure state needs no lock
func newLatencySink() func(in *RouteStats) {
	var lat []int64
	var total int64
	last := time.Now()

	return func(in *RouteStats) {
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
