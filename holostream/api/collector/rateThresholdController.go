// Team 8: rate-based controller for the batch size (version 2).
// On with HOLO_CONTROLLER=rate (HOLO_CONTROLLER=1 runs the threshold
// controller instead). Every second it measures the bytes/s going into one
// pending batch and computes the size that fills in the fill target T (the
// target size). It moves to the target as soon as the rate needs a clearly
// different size, before backpressure shows up. Backpressure and output buffer
// occupancy are the safety net: if there is pressure even at the current size,
// it grows like the threshold controller does.
// T is adaptive: it starts at rateTargetFillTime, grows when a pressure
// increase helped (the pipeline needs bigger batches than T gives), and drifts
// back while there is no pressure.
// Shares its constants and ctrlAction with thresholdController.go.

package collector

import (
	"log"
	"time"
)

const (
	rateTargetFillTime = 5 * time.Millisecond  // starting fill target T, and its lowest value
	rateMaxFillTime    = 50 * time.Millisecond // T never goes above this (well below the timer)
	rateFillDecay      = 0.98                  // T *= this per interval without pressure
	rateUp             = 1.5                   // increase if target >= 1.5x the size
	rateDown           = 2.0                   // decrease if target <= size / 2
)

// numPending: see startThresholdController
func (c *CollectorBase[T]) startRateController(numPending func() int) {
	log.Printf("[CTRL] %s: rate controller on", c.OperatorName)

	go func() {
		prev := c.takeFillSnapshot()

		var fillAvg float64
		fillValid := false
		cooldown := 0
		last, streak := ctrlHold, 0
		var streakTput float64 // bytes/s summed over the intervals of the current streak

		// Adaptive fill target T, in seconds
		fillTarget := rateTargetFillTime.Seconds()

		// "Did it help?" check, only for increases caused by pressure: done
		// once, right after the cool-down of that increase
		var tputAvg float64
		tputValid := false
		checkPending := false
		var checkBefore float64 // bytes/s while under pressure, before the increase
		blockInc := 0           // no pressure increase for this many intervals
		blockDec := 0           // no decrease for this many intervals after a pressure increase

		for !c.fill.stopped.Load() {
			_, occ := c.sleepAndSampleOccupancy(ctrlInterval)
			cur := c.takeFillSnapshot()
			d := diffSnapshots(cur, prev)
			prev = cur

			// Enough data? (same as the threshold controller)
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

			pending := 1
			if numPending != nil {
				if p := numPending(); p > 0 {
					pending = p
				}
			}
			rate := tput / float64(pending) // bytes/s into one pending batch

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

			// No more pressure: growing because of pressure is allowed again,
			// and T drifts back towards its start value
			if bp < ctrlBpLow {
				blockInc = 0
				if occ < ctrlOccLow {
					fillTarget = max(rateTargetFillTime.Seconds(), fillTarget*rateFillDecay)
				}
			}
			if blockInc > 0 {
				blockInc--
			}
			// Not reset by low bp: low bp is what a pressure increase that
			// worked looks like, and decreasing then would undo it
			if blockDec > 0 {
				blockDec--
			}

			// Cool-down after a change: keep measuring, don't decide
			if cooldown > 0 {
				cooldown--
				last, streak = ctrlHold, 0
				continue
			}

			// Did the last pressure increase help? Compares the bytes/s since
			// the increase with the bytes/s while under pressure before it
			if checkPending {
				checkPending = false
				now := c.batchSize.Load()
				if tputAvg >= ctrlMinGain*checkBefore {
					// It helped: the pipeline needs this fill time, keep it as T
					fillTarget = min(max(float64(now)/rate, fillTarget), rateMaxFillTime.Seconds())
					log.Printf("[CTRL] %s: increase helped (%.1f -> %.1f KB/s): fill target T = %.1f ms",
						c.OperatorName, checkBefore/1024, tputAvg/1024, 1000*fillTarget)
				} else {
					// It did not help: the batch size is not the limit. T stays,
					// and once blockDec ends the rate rule shrinks the batch back
					log.Printf("[CTRL] %s: hold at %d: last increase did not help (%.1f -> %.1f KB/s)",
						c.OperatorName, now, checkBefore/1024, tputAvg/1024)
					blockInc = ctrlRetryAfter
				}
			}

			// The target: the size one pending batch fills in T
			minSize, maxSize := c.batchSizeBounds()
			target := min(max(int64(rate*fillTarget), minSize), maxSize)

			size := c.batchSize.Load()
			action, byPressure := ctrlHold, false
			switch {
			// 1. The rate needs a clearly bigger batch: no need to wait for pressure
			case float64(target) >= rateUp*float64(size):
				action = ctrlIncrease
			// 2. Safety net: pressure even at this size (e.g. a slow downstream)
			case blockInc == 0 && fillAvg > ctrlHighFill && (bp > ctrlBpHigh || occ > ctrlOccHigh):
				action, byPressure = ctrlIncrease, true
			// 3. The rate needs a clearly smaller batch, and there is no pressure
			case blockDec == 0 && float64(target) <= float64(size)/rateDown &&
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
				streakTput += tput
			} else {
				last, streak = action, 1
				streakTput = tput
			}
			if streak < ctrlConfirmations {
				continue
			}
			last, streak = ctrlHold, 0

			// Step
			var next int64
			switch {
			case action == ctrlDecrease:
				next = min(target, size) // a decrease never grows the size
			case byPressure:
				factor := ctrlGrow
				if bp > ctrlBpHigh {
					factor = ctrlGrowFast
				}
				next = int64(float64(size) * factor)
			default: // increase because of the rate
				next = max(target, size) // an increase never shrinks the size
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
			reason := "rate"
			if byPressure {
				reason = "pressure"
			}
			log.Printf("[CTRL] %s: %d -> %d (%s by %s: target %d, T %.1f ms, %.1f KB/s per batch, fill %.2f, timer %.0f%%, bp %.1f%%, queue %.2f ms, occ %.0f%%, %.1f KB/s)",
				c.OperatorName, size, next, action, reason, target, 1000*fillTarget, rate/1024,
				fillAvg, 100*timerShare, 100*bp, queueMs, 100*occ, tputAvg/1024)

			if byPressure {
				// Check this increase after its cool-down, against the bytes/s
				// of the confirmation intervals (all under pressure)
				checkBefore, checkPending = streakTput/float64(ctrlConfirmations), true
				blockDec = ctrlRetryAfter // don't undo it right away
			} else {
				checkPending, blockInc = false, 0 // a rate change starts over
			}

			cooldown = ctrlCooldown
			fillValid = false // measure the new size from scratch
			tputValid = false // compare only seconds at the new size
		}
	}()
}
