package collector

import (
	"fmt"
	"log"
	"os"
	"time"
)

// Team 8 addition
// Runtime batch size for the keyby and round robin collectors

func (c *CollectorBase[T]) GetBatchSize() int64 {
	return c.batchSize.Load()
}

func (c *CollectorBase[T]) SetBatchSize(bytes int64) error {
	minSize, maxSize := c.batchSizeBounds()
	if bytes < minSize || bytes > maxSize {
		return fmt.Errorf(
			"batch size %d bytes is outside the allowed range [%d, %d]", bytes, minSize, maxSize,
		)
	}
	c.batchSize.Store(bytes)
	return nil
}

// return smallest and largest batch size that SetBatchSize accepts
func (c *CollectorBase[T]) batchSizeBounds() (int64, int64) {
	minSize := c.Config.MinBatchSize
	if minSize <= 0 {
		minSize = 1
	}

	// TODO (Team 8)
	// Remove the config size comparison once network buffers are sized properly
	maxSize := c.Config.MaxBatchSize
	if maxSize <= 0 {
		maxSize = c.Config.BatchSize
	}

	return minSize, maxSize
}

// Team 8: TEST ONLY - change the batch size on a fixed schedule, to test
// changing it at runtime. Enabled by setting the env var HOLO_BATCH_SCHEDULE
// to the time between changes (e.g. "500ms", "30s"); unset or invalid = off.
// The goroutine sleeps, changes the size, and ends after the last change
func (c *CollectorBase[T]) startTestBatchSchedule() {
	interval, err := time.ParseDuration(os.Getenv("HOLO_BATCH_SCHEDULE"))
	if err != nil || interval <= 0 {
		return
	}

	go func() {
		// shrink, grow above the start (network buffers grow), back to start
		// for _, size := range []int64{4096, 65536, 32768} {

		// Variant B: shrink and back to the start (no 64KB phase, no buffer growth)
		// for _, size := range []int64{4096, 32768} {

		// Variant D: only increases, each step above the current network
		// buffers so they grow (32KB -> 64KB -> 128KB)
		for _, size := range []int64{65536, 131072} {
			time.Sleep(interval)
			if err := c.SetBatchSize(size); err != nil {
				log.Printf("[Team 8] %s: %v", c.OperatorName, err)
				continue
			}
			log.Printf("[Team 8] %s: batch size set to %d bytes",
				c.OperatorName, size)
		}
	}()
}
