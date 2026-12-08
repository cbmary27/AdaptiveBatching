package joinPipeline

import (
	"fmt"
	"github.com/CS-551/HoloStream/batchExperiments/benchkit"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

func quantile(v []int64, p float64) float64 { return float64(v[int(p*float64(len(v)-1))]) / 1e6 }
func newSink() func(*Result) {
	var total, violations, checksum int64
	var oldest, newest, skew []int64
	last := time.Now()
	// Exact duplicate detection is optional: enable for small correctness runs.
	check := os.Getenv("HOLO_JOIN_CHECK") == "1"
	seen := map[int64]bool{}
	expected, _ := strconv.ParseInt(os.Getenv("HOLO_EXPECTED_MATCHES"), 10, 64)
	return func(r *Result) {
		now := time.Now()
		ns := now.UnixNano()
		total++
		checksum += r.V2
		if r.V3 <= 0 || r.V4 < 0 || r.V5 < 0 || r.V6 <= 0 || r.V7 < 1 || r.V7 > 6 {
			violations++
		}
		if check {
			if seen[r.V2] || r.V2 < 0 {
				violations++
			}
			seen[r.V2] = true
		}
		oldest = append(oldest, ns-r.V1)
		newest = append(newest, ns-r.V8)
		skew = append(skew, r.V8-r.V1)
		if now.Sub(last) >= time.Second || (expected > 0 && total == expected) {
			for _, v := range [][]int64{oldest, newest, skew} {
				sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
			}
			log.Printf("[SINK] %d,%d,%d,%.2f,%.2f,%.2f", now.UnixMilli(), len(oldest), total, quantile(oldest, .5), quantile(oldest, .99), quantile(oldest, 1))
			var b strings.Builder
			prev, count := -1, 0
			for _, ns := range oldest {
				k := benchkit.HistBucket(float64(ns) / 1e3)
				if k != prev {
					if count > 0 {
						fmt.Fprintf(&b, "%d:%d,", prev, count)
					}
					prev, count = k, 0
				}
				count++
			}
			fmt.Fprintf(&b, "%d:%d", prev, count)
			log.Printf("[SINKHIST] %d %s", now.UnixMilli(), b.String())
			log.Printf("[JOIN_LATENCY] %d,%.2f,%.2f", now.UnixMilli(), quantile(newest, .99), quantile(skew, .99))
			log.Printf("[CHECK] records=%d violations=%d checksum=%d", total, violations, checksum)
			oldest = oldest[:0]
			newest = newest[:0]
			skew = skew[:0]
			last = now
		}
	}
}
