package collector

// Team 8 addition
// Runtime batch size for the keyby and round robin collectors

func (c* CollectorBase[T]) GetBatchSize() int64 {
	return c.batchSize.Load()
}

func (c *CollectorBase[T]) SetBatchSize(bytes int64) {
	c.batchSize.Store(bytes)
}