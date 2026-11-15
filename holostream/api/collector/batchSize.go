package collector

import "fmt"

// Team 8 addition
// Runtime batch size for the keyby and round robin collectors

func (c* CollectorBase[T]) GetBatchSize() int64 {
	return c.batchSize.Load()
}

func (c *CollectorBase[T]) SetBatchSize(bytes int64) error{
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
	if maxSize <= 0 || maxSize > c.Config.BatchSize {
		maxSize = c.Config.BatchSize
	}

	return minSize, maxSize
}