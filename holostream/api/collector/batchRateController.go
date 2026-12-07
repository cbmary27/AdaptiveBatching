// Team 8: batch rate controller: picks the batch SIZE from the input
// rate and a target fill time. Off unless HOLO_CONTROLLER=batchrate.
//
// Every interval: size = r x D
//   r = bytes per second the batch receives, smoothed
//   D = target fill time (HOLO_BATCH_RATE_FILL_MS, default 20 ms)
// So a batch takes about D to fill at any load. The 200 ms timer is only a
// safety net for very low rates (where r x D is below the minimum size).
//
// keyBy (perChannel = true): every channel (downstream worker) has its own
// pending batch, so each channel gets its own r (from Downstream.SentBytes)
// and its own size (SetChannelBatchSize). A busy key range gets bigger
// batches, a quiet one smaller, and both fill in about D.
// Round robin (perChannel = false): one pending batch, one size for the
// collector (SetBatchSize), r = all bytes the collector sent.

package collector

import (
	"log"
	"os"
	"strconv"
	"time"
)

const (
	batchRateInterval  = time.Second
	batchRateFillMs    = 20.0 // D when HOLO_BATCH_RATE_FILL_MS is unset
	batchRateAlpha     = 0.5  // weight of the newest interval in the smoothed rate
	batchRateMinChange = 0.10 // skip changes smaller than 10%
)

// batchRateTarget: smooths one rate and turns it into a size. One per channel
// (keyBy) or one for the collector (round robin)
type batchRateTarget struct {
	prevBytes int64   // running byte total at the last interval
	rateAvg   float64 // smoothed bytes/s
	valid     bool    // rateAvg has a value
}

// update takes the new running byte total and returns the target size, or
// ok = false if nothing was sent this interval (keep the current size)
func (b *batchRateTarget) update(totalBytes int64, fillMs float64) (size int64, ok bool) {
	sent := totalBytes - b.prevBytes
	b.prevBytes = totalBytes
	if sent <= 0 {
		return 0, false
	}
	rate := float64(sent) / batchRateInterval.Seconds()
	if b.valid {
		b.rateAvg = batchRateAlpha*rate + (1-batchRateAlpha)*b.rateAvg
	} else {
		b.rateAvg, b.valid = rate, true
	}
	return int64(b.rateAvg * fillMs / 1000), true
}

// bigChange: is next at least batchRateMinChange away from size?
func bigChange(size, next int64) bool {
	change := float64(next-size) / float64(size)
	return change >= batchRateMinChange || change <= -batchRateMinChange
}

func (c *CollectorBase[T]) startBatchRateController(perChannel bool) {
	if os.Getenv("HOLO_CONTROLLER") != "batchrate" {
		return
	}
	fillMs := batchRateFillMs
	if v, err := strconv.ParseFloat(os.Getenv("HOLO_BATCH_RATE_FILL_MS"), 64); err == nil && v > 0 {
		fillMs = v
	}
	log.Printf("[BATCHRATE] %s: batch rate controller on (fill time %.0f ms, per channel %v)",
		c.OperatorName, fillMs, perChannel)

	go func() {
		var whole batchRateTarget                 // round robin
		channels := map[uint16]*batchRateTarget{} // keyBy, by worker id
		whole.prevBytes = sum(c.takeFillSnapshot().bytes)

		for !c.fill.stopped.Load() {
			time.Sleep(batchRateInterval)
			minSize, maxSize := c.batchSizeBounds()

			if !perChannel {
				// One pending batch: r = everything the collector sent
				next, ok := whole.update(sum(c.takeFillSnapshot().bytes), fillMs)
				if !ok {
					continue // no traffic: keep the current size
				}
				next = min(max(next, minSize), maxSize)
				size := c.GetBatchSize()
				if !bigChange(size, next) {
					continue
				}
				if err := c.SetBatchSize(next); err != nil {
					log.Printf("[BATCHRATE] %s: %v", c.OperatorName, err)
					continue
				}
				log.Printf("[BATCHRATE] %s: %d -> %d (rate %.1f KB/s)",
					c.OperatorName, size, next, whole.rateAvg/1024)
				continue
			}

			// keyBy: each channel from its own bytes. Read the counters
			// under the lock, because re-config can change c.Downstreams
			totals := map[uint16]int64{}
			sizes := map[uint16]int64{}
			c.Lock()
			for id, ds := range c.Downstreams {
				totals[id] = ds.SentBytes.Load()
				sizes[id] = ds.BatchSize.Load()
			}
			c.Unlock()

			for id, total := range totals {
				t, seen := channels[id]
				if !seen {
					// new channel: start counting from now
					channels[id] = &batchRateTarget{prevBytes: total}
					continue
				}
				next, ok := t.update(total, fillMs)
				if !ok {
					continue
				}
				next = min(max(next, minSize), maxSize)
				if !bigChange(sizes[id], next) {
					continue
				}
				// SetChannelBatchSize logs "[Team 8] op -> worker N: channel batch size a -> b"
				if err := c.SetChannelBatchSize(id, next); err != nil {
					log.Printf("[BATCHRATE] %s: %v", c.OperatorName, err)
					continue
				}
				log.Printf("[BATCHRATE] %s/w%d: %d -> %d (rate %.1f KB/s)",
					c.OperatorName, id, sizes[id], next, t.rateAvg/1024)
			}
		}
	}()
}
