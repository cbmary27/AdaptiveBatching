package metric

import (
	"sync"
	"time"
)

// How often buffer occupancy is sampled. Much shorter than the metrics
// interval, so short spikes are not missed between two reports
const occupancySampleInterval = 10 * time.Millisecond

// Any buffer that can report how many work units it currently holds
// (implemented by buffer.RingBuffer)
type CountableBuffer interface {
	CurCount() int64
}

// Occupancy of one input or output buffer, sampled periodically
type bufferOccupancy struct {

	// Metric name, e.g. "OutputBufferOccupancy[4]"
	name string

	// Sampled buffer and its capacity (# work units)
	buf      CountableBuffer
	capacity float64

	// Samples since the last report
	sum     float64
	max     float64
	samples int
}

// Occupancy values of one buffer since the last report
type occupancyValue struct {
	name string
	avg  float64
	max  float64
}

// All sampled buffers of one task. Buffers are registered from network
// routines and sampled from the sampler routine, so access is locked
type occupancyTracker struct {
	sync.Mutex
	buffers []*bufferOccupancy
}

func (t *occupancyTracker) register(
	name string,
	buf CountableBuffer,
	capacity int64,
) {
	if capacity <= 0 {
		return
	}
	t.Lock()
	defer t.Unlock()
	t.buffers = append(t.buffers, &bufferOccupancy{
		name:     name,
		buf:      buf,
		capacity: float64(capacity),
	})
}

// Take one sample of every registered buffer
func (t *occupancyTracker) sample() {
	t.Lock()
	defer t.Unlock()
	for _, b := range t.buffers {
		fraction := float64(b.buf.CurCount()) / b.capacity
		b.sum += fraction
		b.max = max(b.max, fraction)
		b.samples++
	}
}

// Return the average and max occupancy of every buffer since the last call
// and reset the samples. Both are -1 if there were no samples
func (t *occupancyTracker) getAndReset() []occupancyValue {
	t.Lock()
	defer t.Unlock()
	values := make([]occupancyValue, 0, len(t.buffers))
	for _, b := range t.buffers {
		v := occupancyValue{name: b.name, avg: -1, max: -1}
		if b.samples > 0 {
			v.avg = b.sum / float64(b.samples)
			v.max = b.max
		}
		values = append(values, v)
		b.sum, b.max, b.samples = 0, 0, 0
	}
	return values
}
