package collector

import (
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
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

	// Team 8: every channel follows the collector's size
	c.Lock()
	for _, ds := range c.Downstreams {
		ds.BatchSize.Store(bytes)
	}
	c.Unlock()

	return nil
}

// Team 8: batch size of one channel (downstream worker). Same bounds as
// SetBatchSize
func (c *CollectorBase[T]) SetChannelBatchSize(workerId uint16, bytes int64) error {
	minSize, maxSize := c.batchSizeBounds()
	if bytes < minSize || bytes > maxSize {
		return fmt.Errorf(
			"batch size %d bytes is outside the allowed range [%d, %d]", bytes, minSize, maxSize,
		)
	}
	c.Lock()
	defer c.Unlock()
	ds, ok := c.Downstreams[workerId]
	if !ok {
		return fmt.Errorf("no downstream with worker id %d", workerId)
	}
	//logging
	old := ds.BatchSize.Swap(bytes)
	if old != bytes {
		log.Printf("[Team 8] %s -> worker %d: channel batch size %d -> %d", c.OperatorName, workerId, old, bytes)
	}

	ds.BatchSize.Store(bytes)
	return nil
}

// Team 8: batch size of one channel, or the collector's size if there is no
// such channel
func (c *CollectorBase[T]) GetChannelBatchSize(workerId uint16) int64 {
	c.Lock()
	defer c.Unlock()
	if ds, ok := c.Downstreams[workerId]; ok {
		return ds.BatchSize.Load()
	}
	return c.batchSize.Load()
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

// Team 8: TEST ONLY - give the keyBy collector's channels different batch
// sizes, to test per-channel sizes before a controller sets them.
// HOLO_CHANNEL_SIZES="4096,32768": after HOLO_CHANNEL_SIZES_AFTER (default 5s)
// the channels get these sizes, in order of worker id (the last size is used
// for any further channels). Unset = off
func (c *CollectorBase[T]) startTestChannelSizes() {
	spec := os.Getenv("HOLO_CHANNEL_SIZES")
	if spec == "" {
		return
	}
	var sizes []int64
	for _, s := range strings.Split(spec, ",") {
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil || v <= 0 {
			log.Printf("[Team 8] %s: bad HOLO_CHANNEL_SIZES %q", c.OperatorName, spec)
			return
		}
		sizes = append(sizes, v)
	}
	after := 5 * time.Second
	if d, err := time.ParseDuration(os.Getenv("HOLO_CHANNEL_SIZES_AFTER")); err == nil && d > 0 {
		after = d
	}

	go func() {
		time.Sleep(after)

		// worker ids in a fixed order, so the sizes go to the same channels every run
		c.Lock()
		ids := make([]uint16, 0, len(c.Downstreams))
		for id := range c.Downstreams {
			ids = append(ids, id)
		}
		c.Unlock()
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

		for i, id := range ids {
			size := sizes[min(i, len(sizes)-1)]
			if err := c.SetChannelBatchSize(id, size); err != nil {
				log.Printf("[Team 8] %s: %v", c.OperatorName, err)
			}
		}
	}()
}
