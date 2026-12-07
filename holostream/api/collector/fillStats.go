//new file
//counters for why batches were flushed - full/timeout/watermarks/etc.

package collector

import (
	// "fmt" // Team 8 (comm off): only used by commText / downCommText
	"log"
	"os"
	"sync/atomic"
	"time"

	"github.com/CS-551/HoloStream/internal/buffer"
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
// func (c *CollectorBase[T]) recordFlush(reason flushReason, numBytes uint64) {
// 	c.fill.batches[reason].Add(1)
// 	c.fill.bytes[reason].Add(int64(numBytes))
// 	c.fill.capacity[reason].Add(c.batchSize.Load())
// }

func (c *CollectorBase[T]) recordFlush(reason flushReason, numBytes uint64) {
	c.recordFlushSize(reason, numBytes, c.batchSize.Load())
}

// Team 8: like recordFlush, with the batch size of the channel the batch went to
func (c *CollectorBase[T]) recordFlushSize(reason flushReason, numBytes uint64, size int64) {
	c.fill.batches[reason].Add(1)
	c.fill.bytes[reason].Add(int64(numBytes))
	c.fill.capacity[reason].Add(size)
}

// Team 8: the totals at one moment, as plain numbers
type fillSnapshot struct {
	batches, bytes, capacity    [numFlushReasons]int64
	bpNs, queueNs, queueBatches int64 // from the MetricCollector
	// Team 8 (comm off): commented out, not removed
	// commNs, commBatches         int64 // Team 8: communication time (receiving side)
	// downCommNs, downCommBatches int64 // Team 8: communication time of the outgoing links (back channel)
}

func (c *CollectorBase[T]) takeFillSnapshot() fillSnapshot {
	var s fillSnapshot
	for r := 0; r < int(numFlushReasons); r++ {
		s.batches[r] = c.fill.batches[r].Load()
		s.bytes[r] = c.fill.bytes[r].Load()
		s.capacity[r] = c.fill.capacity[r].Load()
	}
	if c.MetricCollector != nil {
		s.bpNs, s.queueNs, s.queueBatches = c.MetricCollector.ControllerTotals()
		// Team 8 (comm off): commented out, not removed
		// s.commNs, s.commBatches = c.MetricCollector.CommTotals() // Team 8
		// s.downCommNs, s.downCommBatches = c.MetricCollector.DownCommTotals()
	}
	return s
}

// Team 8: how often the output buffers are sampled for occupancy
const occSampleEvery = 10 * time.Millisecond

// Team 8: the output buffers of all channels, copied under the lock because
// re-config changes c.Downstreams. The buffer pointers (not the Downstreams)
// are copied, so a channel removed meanwhile is still safe to read
func (c *CollectorBase[T]) outputBuffers() []*buffer.RingBuffer[T] {
	c.Lock()
	defer c.Unlock()
	bufs := make([]*buffer.RingBuffer[T], 0, len(c.Downstreams))
	for _, ds := range c.Downstreams {
		bufs = append(bufs, ds.OutputBuffer)
	}
	return bufs
}

// Team 8: waits for d while sampling how full each output buffer is.
// Returns the average over all channels and the fullest channel (highest
// average over d, not a single peak), as a share of BufferSize (0..1)
func (c *CollectorBase[T]) sleepAndSampleOccupancy(d time.Duration) (avg, fullest float64) {
	bufs := c.outputBuffers()
	if len(bufs) == 0 || c.Config.BufferSize <= 0 {
		time.Sleep(d)
		return 0, 0
	}
	sums := make([]int64, len(bufs))
	samples := 0
	for end := time.Now().Add(d); time.Now().Before(end); {
		time.Sleep(occSampleEvery)
		for i, b := range bufs {
			sums[i] += b.CurCount()
		}
		samples++
	}
	if samples == 0 {
		return 0, 0
	}
	var total int64
	for _, s := range sums {
		total += s
		fullest = max(fullest, float64(s))
	}
	slots := float64(samples) * float64(c.Config.BufferSize)
	return float64(total) / slots / float64(len(bufs)), fullest / slots
}

func (c *CollectorBase[T]) startFillLog() {
	if os.Getenv("HOLO_FILL_LOG") == "" {
		return
	}
	go func() {
		prev := c.takeFillSnapshot()
		for !c.fill.stopped.Load() {
			//sleeps for one second
			occAvg, occMax := c.sleepAndSampleOccupancy(time.Second) // Team 8: was time.Sleep(time.Second)
			//then takes a snapshot of the current fill stats
			cur := c.takeFillSnapshot()

			// What happened in the last second: now minus a second ago
			d := diffSnapshots(cur, prev)
			prev = cur

			if sum(d.batches) == 0 {
				continue // nothing sent this second
			}
			// Team 8 (comm off): the two %s for comm / down comm are commented out below
			log.Printf("[FILL] %s: size %d, batches full %d timer %d wm %d other %d, fill %.2f (full+timer), %.2f (all), %.1f KB/s, bp %.1f%%, queue %.2f ms, occ %.0f%% (max %.0f%%)",
				c.OperatorName, c.batchSize.Load(),
				d.batches[flushFull], d.batches[flushTimer],
				d.batches[flushWatermark], d.batches[flushOther],
				ratio(d.bytes[flushFull]+d.bytes[flushTimer],
					d.capacity[flushFull]+d.capacity[flushTimer]),
				ratio(sum(d.bytes), sum(d.capacity)),
				float64(sum(d.bytes))/1024,
				100*float64(d.bpNs)/float64(time.Second),
				ratio(d.queueNs, d.queueBatches)/1e6,
				100*occAvg, 100*occMax)
			// Team 8 (comm off): commented out, not removed (format had "%s%s" at the end)
			// commText(d),     // Team 8: communication time, if it receives
			// downCommText(d)) // Team 8: outgoing links (back channel)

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

// Team 8: what happened between two snapshots (cur minus prev)
func diffSnapshots(cur, prev fillSnapshot) fillSnapshot {
	var d fillSnapshot
	for r := 0; r < int(numFlushReasons); r++ {
		d.batches[r] = cur.batches[r] - prev.batches[r]
		d.bytes[r] = cur.bytes[r] - prev.bytes[r]
		d.capacity[r] = cur.capacity[r] - prev.capacity[r]
	}
	d.bpNs = cur.bpNs - prev.bpNs
	d.queueNs = cur.queueNs - prev.queueNs
	d.queueBatches = cur.queueBatches - prev.queueBatches
	// Team 8 (comm off): commented out, not removed
	// d.commNs = cur.commNs - prev.commNs // Team 8
	// d.commBatches = cur.commBatches - prev.commBatches
	// d.downCommNs = cur.downCommNs - prev.downCommNs // Team 8: back channel
	// d.downCommBatches = cur.downCommBatches - prev.downCommBatches
	return d
}

// Team 8 (comm off): commented out, not removed
// // Team 8: average communication time per received batch in ms, and whether
// // this operator received anything (a source never does)
// func commMs(d fillSnapshot) (ms float64, known bool) {
// 	if d.commBatches == 0 {
// 		return 0, false
// 	}
// 	return ratio(d.commNs, d.commBatches) / 1e6, true
// }
//
// // Team 8: ", comm 1.20 ms" for the [FILL] log, "" if nothing was received
// func commText(d fillSnapshot) string {
// 	ms, known := commMs(d)
// 	if !known {
// 		return ""
// 	}
// 	return fmt.Sprintf(", comm %.2f ms", ms)
// }
//
// // Team 8: average communication time per batch on the outgoing links in ms,
// // as reported back by the receivers, and whether there were reports (a sink
// // has no outgoing links)
// func downCommMs(d fillSnapshot) (ms float64, known bool) {
// 	if d.downCommBatches == 0 {
// 		return 0, false
// 	}
// 	return ratio(d.downCommNs, d.downCommBatches) / 1e6, true
// }
//
// // Team 8: ", down comm 1.20 ms" for the logs, "" if there were no reports
// func downCommText(d fillSnapshot) string {
// 	ms, known := downCommMs(d)
// 	if !known {
// 		return ""
// 	}
// 	return fmt.Sprintf(", down comm %.2f ms", ms)
// }
