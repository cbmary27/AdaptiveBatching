package network

import (
	"fmt"
	"os"
)

// Team 8: bytes in front of the batch data (type, size, num records, push time)
const batchHeaderSize = 18

// Team 8: HOLO_BATCH_LOG=1 logs every batch that fits the current network
// buffer (batches that grow the buffer are logged by the grow log)
var logBatches = os.Getenv("HOLO_BATCH_LOG") != ""

// Team 8: Return a buffer that holds at least neededSize bytes. If buf is
// already big enough, it is returned as is. Otherwise a new
// buffer is allocated: the batch data part is rounded up to the next power of
// two (so a slowly growing batch size does not allocate on every batch) and
// the header is added on top, but never larger than maxSize.
func growBuffer(buf []byte, neededSize int, keep int, maxSize int) ([]byte, error) {
	if neededSize <= len(buf) {
		return buf, nil
	}
	if neededSize > maxSize {
		return buf, fmt.Errorf("batch needs %d bytes, more than the max %d",
			neededSize, maxSize)
	}
	// Old version: rounded header + data together, so a power-of-two batch
	// size (e.g. 4096 + 18 = 4114) doubled the buffer (8192)
	// size := 1
	// for size < neededSize {
	// 	size <<= 1
	// }

	// Round only the batch data, then add the header back
	// (e.g. 4096 + 18 = 4114 -> 4114)
	size := 1
	for size < neededSize-batchHeaderSize {
		size <<= 1
	}
	size += batchHeaderSize
	if size > maxSize {
		size = maxSize
	}
	newBuf := make([]byte, size)
	copy(newBuf, buf[:keep])
	return newBuf, nil
}
