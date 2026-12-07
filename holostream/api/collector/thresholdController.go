// Team 8: threshold controller for the batch size (version 1).
// Off unless the env var HOLO_CONTROLLER is set. Every second it checks how
// full the batches were (layer 1), confirms with backpressure and output
// queue time (layer 2), and only then changes the batch size.

package collector

import (
	"log"
	// "math" // Team 8 (comm off): only used for the comm variation (math.Abs)
	"os"
	"time"
)

const (
	ctrlInterval      = time.Second
	ctrlMinBatches    = 5   // full+timer batches needed in an interval to decide
	ctrlCooldown      = 2   // intervals to wait after a change
	ctrlConfirmations = 2   // same decision this many intervals in a row
	ctrlAlpha         = 0.5 // EWMA weight of the newest interval

	// Layer 1: fill threshold
	ctrlHighFill = 0.9
	// Team 8: grow only if most batches leave full. When the timer sends
	// most of them, it sets how many batches leave (one per pending batch
	// every timeout), so a bigger size cannot cut the number of batches
	ctrlMaxTimerShare = 0.5

	// Layer 2: confirmation thresholds
	ctrlBpHigh = 0.05 // blocked 5% of the interval
	ctrlBpLow  = 0.01

	// Steps
	ctrlGrowFast       = 2.0                   // when there is backpressure
	ctrlTargetFillTime = 50 * time.Millisecond // longest a batch should take to fill (a latency cap)
	ctrlShrinkRatio    = 1.5                   // Team 8: decrease when a batch takes >= 1.5x the target to fill

	ctrlMinGain    = 1.10 // the next increase needs >= 10% more bytes/s than before the last one
	ctrlRetryAfter = 5    // intervals to wait before growing again after an increase that did not help (Team 8: was 15, one noisy check under overload blocked a whole phase)

	// heavy backpressure
	ctrlBpHeavy   = 0.5 // heavy backpressure: blocked half the interval
	ctrlGrowHeavy = 4.0 // step under heavy backpressure

	// communication time (receiving side) as a pressure signal: this
	// operator falls behind reading its input, so data waits in the TCP
	// buffers in front of it. Shows up seconds before the sender's bp
	// Team 8: the controller now uses the comm of its OUTGOING links, which
	// the receivers report back (back channel), so the sender, which sets
	// the batch size of the congested link, gets the early signal
	// Team 8 (comm off): commented out, not removed
	// ctrlCommK     = 8.0 // high = calm level + 8x its normal variation ...
	// ctrlCommPolls = 4.0 // ... and at least 4 input polling intervals above it
	// ctrlCommLearn = 2.0 // calm level and variation only learn from intervals within 2x the variation

	// Team 8: no decisions in the first seconds after the controller starts:
	// the start-up backlog would trigger increases the steady rate does not need
	ctrlStartupGrace = 10 * time.Second
)

type ctrlAction int

const (
	ctrlHold ctrlAction = iota
	ctrlIncrease
	ctrlDecrease
)

func (a ctrlAction) String() string {
	switch a {
	case ctrlIncrease:
		return "increase"
	case ctrlDecrease:
		return "decrease"
	}
	return "hold"
}

// numPending returns how many pending batches the collector fills at the same
// time: 1 for round robin (nil), one per downstream for keyBy. Used to turn
// the total rate into the rate one pending batch fills at
func (c *CollectorBase[T]) startThresholdController(numPending func() int) {
	// Team 8: batchtarget / batchrate select the batch target / rate controllers instead
	if v := os.Getenv("HOLO_CONTROLLER"); v == "" || v == "batchtarget" || v == "batchrate" {
		return
	}
	log.Printf("[CTRL] %s: threshold controller on", c.OperatorName)

	go func() {
		//record the current running totals
		prev := c.takeFillSnapshot()
		started := time.Now() // Team 8: for the start-up grace period

		//smoothed fill and queue time
		var fillAvg float64
		fillValid := false
		//cooldown after a change: keep measuring, don't decide
		cooldown := 0
		//last decision and how many intervals in a row it was the same
		last, streak := ctrlHold, 0

		//to check if the last increase helped, we remember the throughput just before it
		var tputAvg float64
		tputValid := false
		var tputBefore float64
		blockInc := 0

		// Team 8 (comm off): commented out, not removed
		// // Team 8: calm level of the communication time (ms), smoothed
		// var commBase float64
		// var commDev float64 // Team 8: its normal variation (smoothed |comm - calm|, ms)
		// commBaseValid := false

		for !c.fill.stopped.Load() {
			time.Sleep(ctrlInterval) // Team 8: no occupancy sampling any more
			cur := c.takeFillSnapshot()
			d := diffSnapshots(cur, prev)
			prev = cur

			// Enough data? Windows only send watermark batches, so they
			// never get past this (the batch size does not matter there)
			n := d.batches[flushFull] + d.batches[flushTimer]
			if n < ctrlMinBatches {
				last, streak = ctrlHold, 0
				continue
			}

			// The signals for this interval
			fill := ratio(d.bytes[flushFull]+d.bytes[flushTimer],
				d.capacity[flushFull]+d.capacity[flushTimer])
			timerShare := ratio(d.batches[flushTimer], n)
			bp := float64(d.bpNs) / float64(ctrlInterval)
			queueMs := ratio(d.queueNs, d.queueBatches) / 1e6
			tput := float64(sum(d.bytes)) / ctrlInterval.Seconds() // bytes/s sent

			// Team 8 (comm off): commented out, not removed
			// // is the communication time far above its calm level?
			// // (sources receive nothing, so it is never known for them). The
			// // calm level only learns from calm intervals
			// // Team 8: outgoing links via the back channel (a source has it now,
			// // a sink has no outgoing links, so it is never known there)
			// comm, commKnown := downCommMs(d)
			//
			// // Team 8: the threshold comes from this pipeline's own numbers:
			// // how much comm normally varies, and at least a few polling
			// // intervals of the input (noise smaller than that is always there)
			// pollMs := float64(c.Config.BufferSleepInterval) / 1e6
			// commLimit := commBase + max(ctrlCommK*commDev, ctrlCommPolls*pollMs)
			// commHigh := commKnown && commBaseValid && comm > commLimit
			//
			// // Team 8: learn only from values close to the calm level (within
			// // 2x the normal variation, or one polling interval), so a building
			// // backlog cannot pull the calm level up step by step
			// near := commBase + max(ctrlCommLearn*commDev, pollMs)
			// if commKnown && bp < ctrlBpLow && (!commBaseValid || comm <= near) {
			// 	if commBaseValid {
			// 		commDev = ctrlAlpha*math.Abs(comm-commBase) + (1-ctrlAlpha)*commDev
			// 		commBase = ctrlAlpha*comm + (1-ctrlAlpha)*commBase
			// 	} else {
			// 		commBase, commBaseValid = comm, true
			// 	}
			// }

			// Smoothed values
			if fillValid {
				fillAvg = ctrlAlpha*fill + (1-ctrlAlpha)*fillAvg
			} else {
				fillAvg, fillValid = fill, true
			}

			if tputValid {
				tputAvg = ctrlAlpha*tput + (1-ctrlAlpha)*tputAvg
			} else {
				tputAvg, tputValid = tput, true
			}

			// No more pressure: the last increase worked, or the situation
			// changed. Nothing left to check, and growing is allowed again
			// (Team 8: comm counts as pressure too, so a comm-triggered
			// increase keeps being checked while comm stays high)
			// if bp < ctrlBpLow && !commHigh { // Team 8 (comm off): original line
			if bp < ctrlBpLow {
				tputBefore, blockInc = 0, 0
			}
			if blockInc > 0 {
				blockInc--
			}

			// Team 8: start-up grace period: keep measuring, do not decide yet
			if time.Since(started) < ctrlStartupGrace {
				last, streak = ctrlHold, 0
				continue
			}

			// Cool-down after a change: keep measuring, don't decide
			if cooldown > 0 {
				cooldown--
				last, streak = ctrlHold, 0
				continue
			}

			// the size that fills in the target fill time at the
			// current rate (bytes/s one pending batch receives x target)
			size := c.batchSize.Load()
			minSize, maxSize := c.batchSizeBounds()
			pending := 1
			if numPending != nil {
				if p := numPending(); p > 0 {
					pending = p
				}
			}
			rate := tput / float64(pending)
			target := min(max(int64(rate*ctrlTargetFillTime.Seconds()), minSize), maxSize)
			fillMs := 0.0 // how long a batch takes to fill at this rate, for the log
			if rate > 0 {
				fillMs = float64(size) / rate * 1e3
			}

			// Main decision:
			// increase if batches leave full and backpressure or occupancy confirms it,
			// decrease (Team 8) if a batch takes >= 2x the target fill time to fill
			// and nothing is under pressure, otherwise hold
			action := ctrlHold
			switch {
			case blockInc == 0 && fillAvg > ctrlHighFill && timerShare < ctrlMaxTimerShare && // Team 8: timer share
				// Team 8: down comm catches a slow receiver (and earlier), bp a slow
				// sender (per-batch cost in its own send path, invisible to comm)
				// (commHigh || bp > ctrlBpHigh): // Team 8 (comm off): original line
				bp > ctrlBpHigh:
				action = ctrlIncrease
			case float64(size) >= ctrlShrinkRatio*float64(target) &&
				// bp < ctrlBpLow && !commHigh: // Team 8 (comm off): original line
				bp < ctrlBpLow:
				action = ctrlDecrease
			}

			// Same decision several intervals in a row
			if action == ctrlHold {
				last, streak = ctrlHold, 0
				continue
			}
			if action == last {
				streak++
			} else {
				last, streak = action, 1
			}
			needed := ctrlConfirmations
			if action == ctrlIncrease && bp > ctrlBpHeavy {
				needed = 1 // Team 8: heavy backpressure is already confirmed
			}
			if streak < needed {
				continue
			}
			last, streak = ctrlHold, 0

			// Step
			var next int64
			if action == ctrlIncrease {
				// Did the last increase help? If the bytes/s did not go up
				// by ctrlMinGain, the batch size is not the limit: hold
				if tputBefore > 0 && tputAvg < ctrlMinGain*tputBefore {
					log.Printf("[CTRL] %s: hold at %d: last increase did not help (%.1f -> %.1f KB/s)",
						c.OperatorName, size, tputBefore/1024, tputAvg/1024)
					tputBefore, blockInc = 0, ctrlRetryAfter
					continue
				}
				factor := ctrlGrowFast // Team 8: 2x for bp or comm (the 1.5x occupancy step is gone)
				if bp > ctrlBpHeavy {
					factor = ctrlGrowHeavy // Team 8: 4x, one big step instead of several overloads
				}
				next = int64(float64(size) * factor)
			} else {
				next = min(target, size) // straight to the target; a decrease never grows the size
			}

			// Clamp to the allowed range and apply
			next = min(max(next, minSize), maxSize)
			if next == size {
				continue
			}
			if err := c.SetBatchSize(next); err != nil {
				log.Printf("[CTRL] %s: %v", c.OperatorName, err)
				continue
			}
			// which rule fired, and the communication time
			reason := "fill time"
			if action == ctrlIncrease {
				switch {
				case bp > ctrlBpHeavy:
					reason = "heavy bp" // first: it decides the 4x step
				// Team 8 (comm off): commented out, not removed
				// case commHigh:
				// 	reason = "down comm"
				default:
					reason = "bp"
				}
			}
			// Team 8 (comm off): original log line, with down comm and its calm level / limit
			// log.Printf("[CTRL] %s: %d -> %d (%s by %s: fill %.2f, fill time %.1f ms, timer %.0f%%, bp %.1f%%, queue %.2f ms%s (calm %.2f ms, limit %.2f ms), %.1f KB/s)",
			// 	c.OperatorName, size, next, action, reason,
			// 	fillAvg, fillMs, 100*timerShare, 100*bp, queueMs, downCommText(d), commBase, commLimit, tputAvg/1024)
			log.Printf("[CTRL] %s: %d -> %d (%s by %s: fill %.2f, fill time %.1f ms, timer %.0f%%, bp %.1f%%, queue %.2f ms, %.1f KB/s)",
				c.OperatorName, size, next, action, reason,
				fillAvg, fillMs, 100*timerShare, 100*bp, queueMs, tputAvg/1024)

			if action == ctrlIncrease {
				tputBefore = tputAvg // check this increase next time
			} else {
				tputBefore, blockInc = 0, 0 // a decrease starts over
			}

			cooldown = ctrlCooldown
			fillValid = false // measure the new size from scratch
			tputValid = false // compare only seconds at the new size
		}
	}()
}
