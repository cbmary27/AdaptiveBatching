// Team 8: batch target controller (Oz): picks the batch SIZE from a target
// batch fullness. Off unless HOLO_CONTROLLER=batchtarget.
// Every interval: new size = current size * f / t, where f is how full the
// batches were (full + timer flushes) and t the target fill (0 < t < 1).
//
// Optional latency cap (HOLO_BATCH_TARGET_MAX_FILL_MS, e.g. 50): the size is also
// kept at or below "rate x that many ms", so a batch never takes longer than
// that to fill. Unset = no cap (plain s * f / t).

package collector

import (
	"log"
	"os"
	"strconv"
	"time"
)

const (
	batchTargetInterval   = time.Second
	batchTargetFill       = 0.8  // t
	batchTargetMinBatches = 5    // full+timer batches needed to decide
	batchTargetMinChange  = 0.10 // skip changes smaller than 10%
)

// numPending: how many batches the collector fills at the same time (nil = 1
// for round robin, one per downstream for keyBy), only used by the cap
func (c *CollectorBase[T]) startBatchTargetController(numPending func() int) {
	if os.Getenv("HOLO_CONTROLLER") != "batchtarget" {
		return
	}
	maxFillMs, _ := strconv.ParseFloat(os.Getenv("HOLO_BATCH_TARGET_MAX_FILL_MS"), 64)
	log.Printf("[BATCHTARGET] %s: batch target controller on (t=%.2f, max fill %.0f ms)",
		c.OperatorName, batchTargetFill, maxFillMs)

	go func() {
		prev := c.takeFillSnapshot()
		for !c.fill.stopped.Load() {
			time.Sleep(batchTargetInterval)
			cur := c.takeFillSnapshot()
			d := diffSnapshots(cur, prev)
			prev = cur

			n := d.batches[flushFull] + d.batches[flushTimer]
			if n < batchTargetMinBatches {
				continue
			}
			f := ratio(d.bytes[flushFull]+d.bytes[flushTimer],
				d.capacity[flushFull]+d.capacity[flushTimer])
			f = min(f, 1.0)

			size := c.GetBatchSize()
			next := int64(float64(size) * f / batchTargetFill)

			// Optional cap: at most what one pending batch receives in maxFillMs
			if maxFillMs > 0 {
				pending := 1
				if numPending != nil {
					pending = max(numPending(), 1)
				}
				rate := float64(sum(d.bytes)) / batchTargetInterval.Seconds() / float64(pending)
				next = min(next, int64(rate*maxFillMs/1000))
			}
			minSize, maxSize := c.batchSizeBounds()
			next = min(max(next, minSize), maxSize)

			change := float64(next-size) / float64(size)
			if change < batchTargetMinChange && change > -batchTargetMinChange {
				continue
			}
			if err := c.SetBatchSize(next); err != nil {
				log.Printf("[BATCHTARGET] %s: %v", c.OperatorName, err)
				continue
			}
			log.Printf("[BATCHTARGET] %s: %d -> %d (f %.2f, %d batches)", c.OperatorName, size, next, f, n)
		}
	}()
}
