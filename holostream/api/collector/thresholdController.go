// Team 8: threshold controller for the batch size (version 1).
// Off unless the env var HOLO_CONTROLLER is set. Every second it checks how
// full the batches were (layer 1), confirms with backpressure and output
// queue time (layer 2), and only then changes the batch size.

package collector

import (
	"log"
	"os"
	"time"
)

const (
	ctrlInterval      = time.Second
	ctrlMinBatches    = 5   // full+timer batches needed in an interval to decide
	ctrlCooldown      = 2   // intervals to wait after a change
	ctrlConfirmations = 2   // same decision this many intervals in a row
	ctrlAlpha         = 0.5 // EWMA weight of the newest interval

	// Layer 1: fill thresholds
	ctrlHighFill      = 0.9
	ctrlLowFill       = 0.5
	ctrlMinTimerShare = 0.5 // decrease only if most batches were timer flushes

	// Layer 2: confirmation thresholds
	ctrlBpHigh = 0.05 // blocked 5% of the interval
	ctrlBpLow  = 0.01

	ctrlOccHigh = 0.3
	ctrlOccLow  = 0.1

	// Steps
	ctrlGrow           = 1.5
	ctrlGrowFast       = 2.0 // when there is backpressure
	ctrlTargetFillTime = 50 * time.Millisecond

	ctrlMinGain    = 1.10 // the next increase needs >= 10% more bytes/s than before the last one
	ctrlRetryAfter = 15   // intervals to wait before growing again after an increase that did not help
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
	if os.Getenv("HOLO_CONTROLLER") == "" {
		return
	}
	if os.Getenv("HOLO_CONTROLLER") == "rate" { // Team 8: the rate-based version
		c.startRateController(numPending)
		return
	}
	log.Printf("[CTRL] %s: threshold controller on", c.OperatorName)

	go func() {
		//record the current running totals
		prev := c.takeFillSnapshot()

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

		for !c.fill.stopped.Load() {
			_, occ := c.sleepAndSampleOccupancy(ctrlInterval)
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
			if bp < ctrlBpLow {
				tputBefore, blockInc = 0, 0
			}
			if blockInc > 0 {
				blockInc--
			}

			// Cool-down after a change: keep measuring, don't decide
			if cooldown > 0 {
				cooldown--
				last, streak = ctrlHold, 0
				continue
			}

			// Layer 1 (fill) + layer 2 (confirm)
			//main decision logic
			//if the fill is too high, increase
			//if too low, decrease, otherwise hold
			//Then check if the decision is confirmed by backpressure and queue time

			action := ctrlHold
			switch {
			case blockInc == 0 && fillAvg > ctrlHighFill && (bp > ctrlBpHigh || occ > ctrlOccHigh):
				action = ctrlIncrease
			case fillAvg < ctrlLowFill && timerShare > ctrlMinTimerShare &&
				bp < ctrlBpLow && occ < ctrlOccLow:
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
			if streak < ctrlConfirmations {
				continue
			}
			last, streak = ctrlHold, 0

			// Step
			size := c.batchSize.Load()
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
				factor := ctrlGrow
				if bp > ctrlBpHigh {
					factor = ctrlGrowFast
				}
				next = int64(float64(size) * factor)
			} else {
				pending := 1
				if numPending != nil {
					if p := numPending(); p > 0 {
						pending = p
					}
				}
				// bytes/s one pending batch receives x target fill time
				rate := float64(sum(d.bytes)) / ctrlInterval.Seconds() / float64(pending)
				next = int64(rate * ctrlTargetFillTime.Seconds())
				next = min(next, size) // a decrease never grows the size
			}

			// Clamp to the allowed range and apply
			minSize, maxSize := c.batchSizeBounds()
			next = min(max(next, minSize), maxSize)
			if next == size {
				continue
			}
			if err := c.SetBatchSize(next); err != nil {
				log.Printf("[CTRL] %s: %v", c.OperatorName, err)
				continue
			}
			log.Printf("[CTRL] %s: %d -> %d (%s: fill %.2f, timer %.0f%%, bp %.1f%%, queue %.2f ms, occ %.0f%%, %.1f KB/s)",
				c.OperatorName, size, next, action,
				fillAvg, 100*timerShare, 100*bp, queueMs, 100*occ, tputAvg/1024)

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
