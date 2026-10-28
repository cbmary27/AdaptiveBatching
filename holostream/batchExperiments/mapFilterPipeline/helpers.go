package batching

import (
	"log"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Shared helpers for every pipeline in this package (env knobs + the
// artificial per-record cost used to create a slow worker).
//
// The HOLO_MAP_DELAY_US / HOLO_DELAY_FILE delay is commented out below. The
// straggler experiments use ARTIFICIAL_DELAY / ARTIFICIAL_DELAY_AFTER in the
// filter instead (see Kafkamapfilter.go), which calls busyWork
//
//   HOLO_MAP_DELAY_US  busy-wait per record, us   (default 0)
//   HOLO_DELAY_FILE    file holding delay in us, re-read every 500ms; set a
//                      DIFFERENT file per worker process to slow ONE worker
//                      while the job is running (overrides HOLO_MAP_DELAY_US)

/******************************************************************************
	                        artificial per-record cost
******************************************************************************/

// Result of the delay work, kept so the compiler cannot drop the computation
var delayWorkResult atomic.Uint64

// Busy-wait for d while doing real work: FNV-1a hash the record payload over
// and over, checking the clock after every pass. Not Sleep: sleeping per
// record costs far more than the delay
func busyWork(d time.Duration, payload string) {
	end := time.Now().Add(d)
	h := uint64(14695981039346656037) // FNV-1a offset basis
	for time.Now().Before(end) {
		for i := 0; i < len(payload); i++ {
			h ^= uint64(payload[i])
			h *= 1099511628211 // FNV-1a prime
		}
	}
	delayWorkResult.Add(h)
}

// var (
// 	delayUs   atomic.Int64
// 	delayOnce sync.Once
// )
//
// func startDelayWatcher() {
// 	delayOnce.Do(func() {
// 		delayUs.Store(int64(envInt("HOLO_MAP_DELAY_US", 0)))
// 		path := os.Getenv("HOLO_DELAY_FILE")
// 		log.Printf("[batching] mapper active, delay file=%q", path)
// 		if path == "" {
// 			return
// 		}
// 		go func() {
// 			for {
// 				if b, err := os.ReadFile(path); err == nil {
// 					v, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
// 					if err == nil {
// 						delayUs.Store(v)
// 					}
// 				}
// 				time.Sleep(500 * time.Millisecond)
// 			}
// 		}()
// 	})
// }
//
// // Busy-wait (not Sleep): sleeping per record costs far more than the delay
// func burn() {
// 	startDelayWatcher()
// 	d := delayUs.Load()
// 	if d <= 0 {
// 		return
// 	}
// 	end := time.Now().Add(time.Duration(d) * time.Microsecond)
// 	for time.Now().Before(end) {
// 	}
// }

/******************************************************************************
	                               env helpers
******************************************************************************/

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

func envIntList(key string, def []int) []int {
	s := os.Getenv(key)
	if s == "" {
		return def
	}
	var out []int
	for _, p := range strings.Split(s, ",") {
		v, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil {
			log.Fatalf("bad int list in %s=%q", key, s)
		}
		out = append(out, v)
	}
	return out
}
