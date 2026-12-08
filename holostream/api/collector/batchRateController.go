// Team 8: batch rate controller: picks the batch SIZE from the input
// rate and a target fill time. Off unless HOLO_CONTROLLER=batchrate.
//
// Every interval: size = r x D
//   r = bytes per second the batch receives, smoothed
//   D = target fill time (HOLO_BATCH_RATE_FILL_MS, default 20 ms)
// So a batch takes about D to fill at any load. The 200 ms timer is only a
// safety net for very low rates (where r x D is below the minimum size).
//
// Adaptive fill time (HOLO_BATCH_RATE_ADAPT=1): D is not fixed but moves
// between HOLO_BATCH_RATE_FILL_MIN_MS (default 5) and
// HOLO_BATCH_RATE_FILL_MAX_MS (default 40), from how busy the receiver is
// (share of time it did not wait for input, from its load reports):
//   busy > 80%: D x 2   (receiver is short on CPU: fewer, bigger batches)
//   busy < 50%: D / 2   (receiver has room: smaller batches, lower latency)
//   else:       keep D
// After a change, D is held for batchAdaptHold intervals so the new size
// can take effect before it is judged. D starts at the minimum.
// Why: a small D gives lower latency at moderate load, a bigger D gives more
// capacity under overload (fewer per-batch costs), so no fixed D wins at
// every load.
//
// keyBy (perChannel = true): every channel (downstream worker) has its own
// pending batch, so each channel gets its own r (from Downstream.SentBytes)
// and its own size (SetChannelBatchSize). A busy key range gets bigger
// batches, a quiet one smaller, and both fill in about D. With the adaptive
// fill time, each channel also has its own D, from its own receiver.
// Round robin (perChannel = false): one pending batch, one size for the
// collector (SetBatchSize), r = all bytes the collector sent. With the
// adaptive fill time, the busiest receiver decides the one D.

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

	// adaptive fill time (HOLO_BATCH_RATE_ADAPT=1)
	batchAdaptMinMs    = 5.0  // smallest D (HOLO_BATCH_RATE_FILL_MIN_MS)
	batchAdaptMaxMs    = 40.0 // largest D (HOLO_BATCH_RATE_FILL_MAX_MS)
	batchAdaptBusyHigh = 0.80 // receiver busier than this: D x 2
	batchAdaptBusyLow  = 0.50 // receiver less busy than this: D / 2
	batchAdaptHold     = 2    // intervals to keep D after a change
)

// batchRateTarget: smooths one rate and turns it into a size. One per channel
// (keyBy) or one for the collector (round robin)
type batchRateTarget struct {
	prevBytes int64   // running byte total at the last interval
	rateAvg   float64 // smoothed bytes/s
	valid     bool    // rateAvg has a value
	fill      fillTime
	load      recvLoad // keyBy: this channel's receiver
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

// fillTime: the target fill time D. Fixed (minMs = maxMs) unless adaptive
type fillTime struct {
	ms, minMs, maxMs float64
	hold             int // intervals left before D may change again
}

// adjust moves D from the receiver's busy share; true if D changed
func (f *fillTime) adjust(busy float64) bool {
	if f.hold > 0 {
		f.hold--
		return false
	}
	next := f.ms
	switch {
	case busy > batchAdaptBusyHigh:
		next = min(f.ms*2, f.maxMs)
	case busy < batchAdaptBusyLow:
		next = max(f.ms/2, f.minMs)
	}
	if next == f.ms {
		return false
	}
	f.ms, f.hold = next, batchAdaptHold
	return true
}

// recvLoad: turns a receiver's running idle/elapsed totals (Downstream
// RecvIdleNs, RecvElapsedNs) into its busy share over each interval
type recvLoad struct {
	prevIdle, prevElapsed int64
	seen                  bool
}

// busy returns 1 - idle/elapsed since the last call, or ok = false if there
// is no new load report (or this is the first call)
func (l *recvLoad) busy(idle, elapsed int64) (float64, bool) {
	dIdle, dElapsed := idle-l.prevIdle, elapsed-l.prevElapsed
	l.prevIdle, l.prevElapsed = idle, elapsed
	if !l.seen {
		l.seen = true
		return 0, false
	}
	if dElapsed <= 0 {
		return 0, false
	}
	return min(max(1-float64(dIdle)/float64(dElapsed), 0), 1), true
}

// bigChange: is next at least batchRateMinChange away from size?
func bigChange(size, next int64) bool {
	change := float64(next-size) / float64(size)
	return change >= batchRateMinChange || change <= -batchRateMinChange
}

// envMs reads a positive number of milliseconds, or returns def
func envMs(key string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(key), 64); err == nil && v > 0 {
		return v
	}
	return def
}

func (c *CollectorBase[T]) startBatchRateController(perChannel bool) {
	if os.Getenv("HOLO_CONTROLLER") != "batchrate" {
		return
	}
	// Team 8: the busy controller also sets batch sizes; two controllers on the
	// same collector would fight, so refuse to start instead of mixing them
	if os.Getenv("HOLO_BUSY_CONTROLLER") != "" {
		log.Fatalf("[BATCHRATE] %s: HOLO_CONTROLLER=batchrate and HOLO_BUSY_CONTROLLER are both set; enable only one batch size controller", c.OperatorName)
	}
	adaptive := os.Getenv("HOLO_BATCH_RATE_ADAPT") == "1"
	var start fillTime
	if adaptive {
		lo := envMs("HOLO_BATCH_RATE_FILL_MIN_MS", batchAdaptMinMs)
		hi := max(envMs("HOLO_BATCH_RATE_FILL_MAX_MS", batchAdaptMaxMs), lo)
		start = fillTime{ms: lo, minMs: lo, maxMs: hi}
		log.Printf("[BATCHRATE] %s: batch rate controller on (adaptive fill time %.0f-%.0f ms, per channel %v)",
			c.OperatorName, lo, hi, perChannel)
	} else {
		ms := envMs("HOLO_BATCH_RATE_FILL_MS", batchRateFillMs)
		start = fillTime{ms: ms, minMs: ms, maxMs: ms}
		log.Printf("[BATCHRATE] %s: batch rate controller on (fill time %.0f ms, per channel %v)",
			c.OperatorName, ms, perChannel)
	}

	go func() {
		whole := batchRateTarget{fill: start}     // round robin
		loads := map[uint16]*recvLoad{}           // round robin: every receiver
		channels := map[uint16]*batchRateTarget{} // keyBy, by worker id
		whole.prevBytes = sum(c.takeFillSnapshot().bytes)

		for !c.fill.stopped.Load() {
			time.Sleep(batchRateInterval)
			minSize, maxSize := c.batchSizeBounds()

			// Read the counters under the lock, because re-config can
			// change c.Downstreams
			totals := map[uint16]int64{}
			sizes := map[uint16]int64{}
			idles := map[uint16]int64{}
			elapsed := map[uint16]int64{}
			c.Lock()
			for id, ds := range c.Downstreams {
				totals[id] = ds.SentBytes.Load()
				sizes[id] = ds.BatchSize.Load()
				idles[id] = ds.RecvIdleNs.Load()
				elapsed[id] = ds.RecvElapsedNs.Load()
			}
			c.Unlock()

			if !perChannel {
				// One pending batch: r = everything the collector sent,
				// D from the busiest receiver
				if adaptive {
					worst, got := 0.0, false
					for id := range idles {
						l := loads[id]
						if l == nil {
							l = &recvLoad{}
							loads[id] = l
						}
						if b, ok := l.busy(idles[id], elapsed[id]); ok {
							worst, got = max(worst, b), true
						}
					}
					old := whole.fill.ms
					if got && whole.fill.adjust(worst) {
						log.Printf("[BATCHRATE] %s: fill time %.0f -> %.0f ms (busiest receiver %.0f%%)",
							c.OperatorName, old, whole.fill.ms, 100*worst)
					}
				}
				next, ok := whole.update(sum(c.takeFillSnapshot().bytes), whole.fill.ms)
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

			// keyBy: each channel from its own bytes (and its own receiver)
			for id, total := range totals {
				t, seen := channels[id]
				if !seen {
					// new channel: start counting from now
					t = &batchRateTarget{prevBytes: total, fill: start}
					t.load.busy(idles[id], elapsed[id])
					channels[id] = t
					continue
				}
				if adaptive {
					old := t.fill.ms
					if b, ok := t.load.busy(idles[id], elapsed[id]); ok && t.fill.adjust(b) {
						log.Printf("[BATCHRATE] %s/w%d: fill time %.0f -> %.0f ms (receiver busy %.0f%%)",
							c.OperatorName, id, old, t.fill.ms, 100*b)
					}
				}
				next, ok := t.update(total, t.fill.ms)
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
