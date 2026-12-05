package joinPipeline

import (
	"log"
	"os"
	"sort"
	"strconv"
	"time"
)

// Deterministic values shared by producer and correctness checker.
func TripValues(id int64) (int64, int64)    { return 10 + id%190, 120 + id%1800 }
func PaymentValue(id int64) int64           { d, t := TripValues(id); return Fare(d, t) + id%501 }
func quantile(v []int64, p float64) float64 { return float64(v[int(p*float64(len(v)-1))]) / 1e6 }
func newSink() func(*Result) {
	var total, violations, checksum int64
	var oldest, newest, skew, post []int64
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
		d, t := TripValues(r.V2)
		if r.V3 != Fare(d, t) || r.V4 != PaymentValue(r.V2) || r.V7 != r.V4-r.V3 {
			violations++
		}
		if check {
			if seen[r.V2] || r.V2 < 0 || (expected > 0 && r.V2 >= expected) {
				violations++
			}
			seen[r.V2] = true
		}
		oldest = append(oldest, ns-r.V1)
		newest = append(newest, ns-r.V5)
		skew = append(skew, r.V5-r.V1)
		post = append(post, ns-r.V6)
		if now.Sub(last) >= time.Second || (expected > 0 && total == expected) {
			for _, v := range [][]int64{oldest, newest, skew, post} {
				sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
			}
			log.Printf("[SINK] %d,%d,%d,%.2f,%.2f,%.2f", now.UnixMilli(), len(oldest), total, quantile(oldest, .5), quantile(oldest, .99), quantile(oldest, 1))
			log.Printf("[JOIN_LATENCY] %d,%.2f,%.2f,%.2f", now.UnixMilli(), quantile(newest, .99), quantile(skew, .99), quantile(post, .99))
			log.Printf("[CHECK] records=%d violations=%d checksum=%d", total, violations, checksum)
			oldest = oldest[:0]
			newest = newest[:0]
			skew = skew[:0]
			post = post[:0]
			last = now
		}
	}
}
