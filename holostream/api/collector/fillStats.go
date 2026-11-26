//new file
//counters for why batches were flushed - full/timeout/watermarks/etc.

package collector

import (
	"log"
	"os"
	"sync/atomic"
	"time"
)

type flushReason int

const (
	flushFull flushReason = iota
	flushTimer
	flushWatermark
	flushOther
	numFlushReasons
)

type fillStats struct {
	batches  [numFlushReasons]atomic.Int64
	bytes    [numFlushReasons]atomic.Int64
	capacity [numFlushReasons]atomic.Int64 // batch size in effect when sent
	stopped  atomic.Bool                   // set when the collector terminates
}

// Called once per batch sent: 3 atomic adds and 1 atomic load
func (c *CollectorBase[T]) recordFlush(reason flushReason, numBytes uint64) {
	c.fill.batches[reason].Add(1)
	c.fill.bytes[reason].Add(int64(numBytes))
	c.fill.capacity[reason].Add(c.batchSize.Load())
}

// Team 8: the totals at one moment, as plain numbers
type fillSnapshot struct {
	batches, bytes, capacity [numFlushReasons]int64
}

func (c *CollectorBase[T]) takeFillSnapshot() fillSnapshot {
	var s fillSnapshot
	for r := 0; r < int(numFlushReasons); r++ {
		s.batches[r] = c.fill.batches[r].Load()
		s.bytes[r] = c.fill.bytes[r].Load()
		s.capacity[r] = c.fill.capacity[r].Load()
	}
	return s
}

func (c *CollectorBase[T]) startFillLog() {
	if os.Getenv("HOLO_FILL_LOG") == "" {
		return
	}
	go func() {
		prev := c.takeFillSnapshot()
		for !c.fill.stopped.Load() {
			//sleeps for one second
			time.Sleep(time.Second)
			//then takes a snapshot of the current fill stats
			cur := c.takeFillSnapshot()

			// What happened in the last second: now minus a second ago
			var d fillSnapshot
			for r := 0; r < int(numFlushReasons); r++ {
				d.batches[r] = cur.batches[r] - prev.batches[r]
				d.bytes[r] = cur.bytes[r] - prev.bytes[r]
				d.capacity[r] = cur.capacity[r] - prev.capacity[r]
			}
			prev = cur

			if sum(d.batches) == 0 {
				continue // nothing sent this second
			}
			log.Printf("[FILL] %s: size %d, batches full %d timer %d wm %d other %d, fill %.2f (full+timer), %.2f (all), %.1f KB/s",
				c.OperatorName, c.batchSize.Load(),
				d.batches[flushFull], d.batches[flushTimer],
				d.batches[flushWatermark], d.batches[flushOther],
				ratio(d.bytes[flushFull]+d.bytes[flushTimer],
					d.capacity[flushFull]+d.capacity[flushTimer]),
				ratio(sum(d.bytes), sum(d.capacity)),
				float64(sum(d.bytes))/1024)
		}
	}()
}

// a / b, or 0 if b is 0
func ratio(a, b int64) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

func sum(v [numFlushReasons]int64) int64 {
	var s int64
	for _, x := range v {
		s += x
	}
	return s
}
