package worker

// Team 8: batch size schedule for the overhead experiments.
//
// Lets a running job change its batch size at fixed times, without a
// coordinator command. Every worker reads two environment variables:
//
//	HOLO_BATCH_SCHEDULE="0:8192,140:32768,220:131072"   seconds:bytes, in time order
//	HOLO_BATCH_SCHEDULE_START=1763900000000             time 0 of the schedule, Unix ms
//
// HOLO_BATCH_SCHEDULE_START is the same number on every node, so all tasks
// change size at the same moment (the nodes' clocks are kept in sync by NTP).
// Without it, time 0 is the moment the task was set up.
//
// Each change is logged as:  [BATCHSIZE] unix_ms,task,bytes
//
// If HOLO_BATCH_SCHEDULE is not set, nothing happens.

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

// What a collector needs to offer for the schedule to work on it. The keyby
// and round robin collectors have both methods (api/collector/batchSize.go)
type runtimeBatchSizer interface {
	GetBatchSize() int64
	SetBatchSize(bytes int64) error
}

// One entry of the schedule: at time `at` after time 0, use `bytes`
type batchScheduleStep struct {
	at    time.Duration
	bytes int64
}

// "0:8192,140:32768" -> [{0s 8192} {140s 32768}]
func parseBatchSchedule(text string) ([]batchScheduleStep, error) {
	var steps []batchScheduleStep
	for _, entry := range strings.Split(text, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.Split(entry, ":")
		if len(parts) != 2 {
			return nil, fmt.Errorf("entry %q is not seconds:bytes", entry)
		}
		seconds, err := strconv.ParseFloat(parts[0], 64)
		if err != nil || seconds < 0 {
			return nil, fmt.Errorf("entry %q: bad time %q", entry, parts[0])
		}
		bytes, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || bytes <= 0 {
			return nil, fmt.Errorf("entry %q: bad size %q", entry, parts[1])
		}
		at := time.Duration(seconds * float64(time.Second))
		if len(steps) > 0 && at < steps[len(steps)-1].at {
			return nil, fmt.Errorf("entry %q: times must be in order", entry)
		}
		steps = append(steps, batchScheduleStep{at: at, bytes: bytes})
	}
	if len(steps) == 0 {
		return nil, fmt.Errorf("schedule is empty")
	}
	return steps, nil
}

// Called once the assigned task is set up. Starts the schedule in the
// background if HOLO_BATCH_SCHEDULE is set
func (w *Worker) startBatchSchedule() {
	text := os.Getenv("HOLO_BATCH_SCHEDULE")
	if text == "" {
		return
	}
	steps, err := parseBatchSchedule(text)
	if err != nil {
		log.Fatalf("[BATCHSIZE] HOLO_BATCH_SCHEDULE: %v\n", err)
	}

	task := fmt.Sprintf("%s@%d", w.AssignedTask.GetName(), w.WorkerId)

	// The sink sends nothing, so it has no collector
	sizer, ok := w.AssignedTask.GetCollector().(runtimeBatchSizer)
	if !ok {
		log.Printf("[BATCHSIZE] task %s has no runtime batch size, schedule not used\n", task)
		return
	}

	start := time.Now()
	if ms := os.Getenv("HOLO_BATCH_SCHEDULE_START"); ms != "" {
		value, err := strconv.ParseInt(ms, 10, 64)
		if err != nil {
			log.Fatalf("[BATCHSIZE] HOLO_BATCH_SCHEDULE_START %q is not Unix ms\n", ms)
		}
		start = time.UnixMilli(value)
	}

	log.Printf(
		"[BATCHSIZE] task %s: %d steps, time 0 in %.1f s, size now %d bytes\n",
		task, len(steps), time.Until(start).Seconds(), sizer.GetBatchSize(),
	)
	go runBatchSchedule(sizer, steps, start, task)
}

func runBatchSchedule(
	sizer runtimeBatchSizer,
	steps []batchScheduleStep,
	start time.Time,
	task string,
) {
	for _, step := range steps {
		if wait := time.Until(start.Add(step.at)); wait > 0 {
			time.Sleep(wait)
		}
		if err := sizer.SetBatchSize(step.bytes); err != nil {
			log.Printf("[BATCHSIZE] task %s: %v\n", task, err)
			continue
		}
		log.Printf("[BATCHSIZE] %d,%s,%d\n", time.Now().UnixMilli(), task, step.bytes)
	}
}
