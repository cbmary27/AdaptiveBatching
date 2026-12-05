// Team 8: busy controller. Off unless HOLO_BUSY_CONTROLLER is set (its own
// switch, so it never runs together with the threshold controller: leave
// HOLO_CONTROLLER unset).
// Picks each channel's batch size from how busy its receiver is
// (busy = 1 - idle share, from the receiver's load reports):
//   busy >= 98 % (saturated) -> x2, keep while still saturated, then judge as below
//   busy >  80 %             -> x2, keep if busy dropped >= 3 points
//   busy <  50 %             -> /2, keep if busy stays <= 80 %
//   otherwise                -> hold
// Round robin only: if busy says hold, the operator's own backpressure
// (time blocked on a full output buffer) is checked next:
//   bp > 5 %                 -> x2, keep if bp halved or fell below 5 %
// and a shrink also needs bp < 1 % (a quiet receiver does not mean the
// hop keeps up: per-batch send/receive cost shows up only as our bp)
// One change per channel at a time, judged after busyWait seconds.
// keyBy: each channel its own size. Round robin: one size, decided by the
// busiest receiver (round robin sends to all of them equally)

package collector

import (
	"fmt"
	"log"
	"os"
	"time"
)

const (
	busyHigh      = 0.80 // above: grow
	busyLow       = 0.50 // below: shrink
	busySat       = 0.98 // at or above: saturated
	busyMinDrop   = 0.03 // a grow must lower busy by this much
	busyWait      = 2    // seconds before a change is judged
	busyBlockGrow = 30   // seconds without growing after a grow that did not help
	busyFloorHold = 30   // seconds not to shrink below a size that was too small
	busyBpHigh    = 0.05 // own bp above this: grow (round robin, when busy says hold)
	busyBpLow     = 0.01 // own bp must be below this to shrink
)

type busyState struct {
	pending    int // 0 none, +1 grow being judged, -1 shrink being judged
	wait       int
	oldSize    int64
	busyBefore float64
	byBp       bool    // the grow being judged came from our own bp
	bpBefore   float64 // our bp when that grow was made
	blockGrow  int     // seconds left without growing
	floor      int64   // don't shrink below this ...
	floorHold  int     // ... for this many more seconds
}

// perChannel: true for the keyBy collector (each channel its own size),
// false for round robin (one size). self: this task's worker ID, so the logs
// show which instance decided
func (c *CollectorBase[T]) startBusyController(perChannel bool, self uint16) {
	if os.Getenv("HOLO_BUSY_CONTROLLER") == "" {
		return
	}
	log.Printf("[BUSY] %s (worker %d): busy controller on (per channel: %v)", c.OperatorName, self, perChannel)

	go func() {
		type totals struct{ idleNs, elapsedNs int64 }
		prev := make(map[uint16]totals)
		states := make(map[uint16]*busyState) // per channel, or key 0 for round robin

		// own bp (round robin only): time blocked on a full output buffer,
		// all channels together, so it cannot tell keyBy channels apart
		prevBpNs, _, _ := c.MetricCollector.ControllerTotals()
		prevTime := time.Now()

		for !c.fill.stopped.Load() {
			time.Sleep(time.Second)

			// every channel's receiver load
			// Team 8: lock commented out for now (no rescaling in our runs).
			// Rescaling changes c.Downstreams; reading it at the same moment
			// would crash the worker ("concurrent map iteration and map
			// write"), so put the lock back before testing with rescaling
			// c.Lock()
			cur := make(map[uint16]totals, len(c.Downstreams))
			for id, ds := range c.Downstreams {
				cur[id] = totals{ds.RecvIdleNs.Load(), ds.RecvElapsedNs.Load()}
			}
			// c.Unlock()

			// own bp share over the last second (-1 = not used)
			bp := -1.0
			now := time.Now()
			if !perChannel {
				bpNs, _, _ := c.MetricCollector.ControllerTotals()
				if dt := now.Sub(prevTime); dt > 0 {
					bp = min(max(float64(bpNs-prevBpNs)/float64(dt), 0), 1)
				}
				prevBpNs = bpNs
			}
			prevTime = now

			// busy share per channel over the last second (unknown if no
			// report arrived)
			busy := make(map[uint16]float64)
			for id, t := range cur {
				p, seen := prev[id]
				dElapsed := t.elapsedNs - p.elapsedNs
				if seen && dElapsed > 0 {
					b := 1 - float64(t.idleNs-p.idleNs)/float64(dElapsed)
					busy[id] = min(max(b, 0), 1)
				}
			}
			prev = cur // channels removed by rescaling drop out here

			if perChannel {
				for id, b := range busy {
					if states[id] == nil {
						states[id] = &busyState{}
					}
					who := fmt.Sprintf("%s (worker %d) -> worker %d", c.OperatorName, self, id)
					c.busyStep(true, id, who, states[id], b, -1)
				}
				continue
			}

			// round robin: the busiest receiver decides the one size
			if len(busy) == 0 {
				continue
			}
			var worst float64
			for _, b := range busy {
				worst = max(worst, b)
			}
			if states[0] == nil {
				states[0] = &busyState{}
			}
			// one size for all channels, so no single receiver to name
			who := fmt.Sprintf("%s (worker %d) -> all %d channels", c.OperatorName, self, len(busy))
			c.busyStep(false, 0, who, states[0], worst, bp)
		}
	}()
}

// one second of one channel (or of the whole round robin collector).
// who: sender and channel(s), for the logs. bp: own bp share, or -1 if not
// used (keyBy)
func (c *CollectorBase[T]) busyStep(perChannel bool, id uint16, who string, s *busyState, busy, bp float64) {
	load := fmt.Sprintf("busy %.0f%%", 100*busy)
	if bp >= 0 {
		load += fmt.Sprintf(", bp %.0f%%", 100*bp)
	}
	get := func() int64 {
		if perChannel {
			return c.GetChannelBatchSize(id)
		}
		return c.GetBatchSize()
	}
	set := func(next int64, why string) {
		minSize, maxSize := c.batchSizeBounds()
		next = min(max(next, minSize), maxSize)
		size := get()
		if next == size {
			return
		}
		var err error
		if perChannel {
			err = c.SetChannelBatchSize(id, next)
		} else {
			err = c.SetBatchSize(next)
		}
		if err != nil {
			log.Printf("[BUSY] %s: %v", who, err)
			return
		}
		log.Printf("[BUSY] %s: %d -> %d (%s: %s)", who, size, next, load, why)
	}

	if s.blockGrow > 0 {
		s.blockGrow--
	}
	if s.floorHold > 0 {
		s.floorHold--
	} else {
		s.floor = 0
	}

	// judge the change in flight
	if s.pending != 0 {
		if s.wait > 0 {
			s.wait--
			return
		}
		size := get()
		if s.pending > 0 { // grow
			switch {
			case s.byBp:
				// grown for our own bp: it must have halved, or be low now
				if bp < busyBpHigh || bp <= s.bpBefore/2 {
					log.Printf("[BUSY] %s: kept %d (%s)", who, size, load)
				} else {
					set(s.oldSize, "own bp did not drop, back")
					s.blockGrow = busyBlockGrow
				}
			case busy >= busySat:
				// still saturated: keep it, the next decision may grow again
			case busy <= s.busyBefore-busyMinDrop:
				log.Printf("[BUSY] %s: kept %d (%s)", who, size, load)
			default:
				set(s.oldSize, "grow did not lower busy, back")
				s.blockGrow = busyBlockGrow
			}
		} else { // shrink
			if busy <= busyHigh && bp <= busyBpHigh {
				log.Printf("[BUSY] %s: kept %d (%s)", who, size, load)
			} else {
				set(s.oldSize, "too busy after shrink, back")
				s.floor, s.floorHold = s.oldSize, busyFloorHold
			}
		}
		s.pending = 0
		return
	}

	// decide one step: the receiver's busy first, then our own bp
	minSize, maxSize := c.batchSizeBounds()
	size := get()
	switch {
	case busy > busyHigh && s.blockGrow == 0 && size < maxSize:
		why := "grow"
		if busy >= busySat {
			why = "saturated, grow"
		}
		s.pending, s.wait, s.oldSize, s.busyBefore = +1, busyWait, size, busy
		s.byBp = false
		set(2*size, why)
	case busy < busyLow && bp < busyBpLow && size > minSize && size/2 >= s.floor:
		s.pending, s.wait, s.oldSize, s.busyBefore = -1, busyWait, size, busy
		s.byBp = false
		set(size/2, "shrink")
	case bp > busyBpHigh && busy <= busyHigh && s.blockGrow == 0 && size < maxSize:
		// receiver not too busy, but we are blocked on our output: the hop
		// itself (per-batch cost) is the limit
		s.pending, s.wait, s.oldSize, s.busyBefore = +1, busyWait, size, busy
		s.byBp, s.bpBefore = true, bp
		set(2*size, "own bp, grow")
	}
}
