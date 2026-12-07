package skewPipeline

import (
	"fmt"
	"log"
	"os"
	// "sort" // Team 8: only used by logSinkLatency (commented out below)
	"strconv"
	"strings"
	"time"

	"github.com/CS-551/HoloStream/batchExperiments/benchkit"
)

// Team 8: env knobs, the rate phases (shared with the producer) and the
// latency sink. Same sink output as the taxi and kafka-map-filter pipelines,
// so the same scripts read all of them:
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

// Phase of the producer's workload: a rate (records/s) for a duration, and
// the share of the records that come from one hot device (0 = uniform)
type Phase struct {
	Rate      float64
	Duration  time.Duration
	HotShare  float64
	HotDevice int64
}

// ParsePhases reads "rate:duration[:share@device],...", e.g.
// "5000:30s,60000:60s:0.8@7,60000:60s:0.8@12,60000:60s"
// (60000/s with 80 % from device 7, then from device 12, then uniform)
func ParsePhases(s string) ([]Phase, error) {
	var phases []Phase
	for _, part := range strings.Split(s, ",") {
		f := strings.Split(strings.TrimSpace(part), ":")
		if len(f) != 2 && len(f) != 3 {
			return nil, fmt.Errorf("phase %q: want rate:duration[:share@device]", part)
		}
		rate, err := strconv.ParseFloat(f[0], 64)
		if err != nil || rate <= 0 {
			return nil, fmt.Errorf("phase %q: bad rate", part)
		}
		dur, err := time.ParseDuration(f[1])
		if err != nil || dur <= 0 {
			return nil, fmt.Errorf("phase %q: bad duration", part)
		}
		ph := Phase{Rate: rate, Duration: dur}
		if len(f) == 3 {
			shareStr, devStr, ok := strings.Cut(f[2], "@")
			if !ok {
				return nil, fmt.Errorf("phase %q: want share@device", part)
			}
			ph.HotShare, err = strconv.ParseFloat(shareStr, 64)
			if err != nil || ph.HotShare < 0 || ph.HotShare > 1 {
				return nil, fmt.Errorf("phase %q: share must be 0..1", part)
			}
			ph.HotDevice, err = strconv.ParseInt(devStr, 10, 64)
			if err != nil || ph.HotDevice < 0 {
				return nil, fmt.Errorf("phase %q: bad device", part)
			}
		}
		phases = append(phases, ph)
	}
	if len(phases) == 0 {
		return nil, fmt.Errorf("no phases in %q", s)
	}
	return phases, nil
}

// Sink that logs end-to-end latency (now - creation time in V1) once a
// second. The sink has parallelism 1, so the closure state needs no lock
//
// It also checks the records. Per device, the reading count (V3) must go up
// by exactly 1 from one record to the next: a jump means records were lost,
// a repeat or a step back means a duplicate or reordering. Every 10 s:
//
//	[CHECK] records N, devices D, anomalies A, violations V, checksum C
//
// where C is the sum of all reading counts received. The first 10
// violations are logged one by one
func newLatencySink() func(in *Stats) {
	// var lat []int64
	// var total int64
	// last := time.Now()
	// Team 8: latency through benchkit, the same as the other benchmark
	// pipelines: [SINK] plus [SINKHIST] histograms, so the experiment harness
	// gets exact percentiles
	lat := benchkit.NewLatencySink()

	lastCount := make(map[int64]int64) // device ID -> last reading count seen
	var violations, checksum, anomalies int64
	lastCheck := time.Now()

	return func(in *Stats) {
		// lat = append(lat, time.Now().UnixNano()-in.V1)
		// total++
		lat.Observe(in.V1)

		if want := lastCount[in.V2] + 1; in.V3 != want {
			violations++
			if violations <= 10 {
				log.Printf("[CHECK] device %d: expected count %d, got %d\n", in.V2, want, in.V3)
			}
		}
		lastCount[in.V2] = in.V3
		checksum += in.V3
		if in.V8 != 0 {
			anomalies++
		}

		// if time.Since(last) >= time.Second {
		// 	logSinkLatency(lat, total)
		// 	lat = lat[:0]
		// 	last = time.Now()
		// }
		if time.Since(lastCheck) >= 10*time.Second {
			log.Printf("[CHECK] records %d, devices %d, anomalies %d, violations %d, checksum %d\n",
				lat.Total(), len(lastCount), anomalies, violations, checksum)
			// Team 8: the same in the format the experiment harness reads
			// (analyze.read_check), devices counted as "routes"
			log.Printf("[CHECK] records %d, routes %d, violations %d, checksum %d\n",
				lat.Total(), len(lastCount), violations, checksum)
			lastCheck = time.Now()
		}
	}
}

// Team 8: replaced by benchkit.LatencySink (see newLatencySink)
// func logSinkLatency(lat []int64, total int64) {
// 	if len(lat) == 0 {
// 		return
// 	}
// 	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
// 	q := func(p float64) float64 {
// 		return float64(lat[int(p*float64(len(lat)-1))]) / 1e6
// 	}
// 	log.Printf("[SINK] %d,%d,%d,%.2f,%.2f,%.2f\n",
// 		time.Now().UnixMilli(), len(lat), total, q(0.50), q(0.99), q(1.0))
// }
