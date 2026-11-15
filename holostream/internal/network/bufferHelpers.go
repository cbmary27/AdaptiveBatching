package network

import "fmt"

// Team 8: Return a buffer that holds at least neededSize bytes. If buf is
// already big enough, it is returned as is. Otherwise a new
// buffer is allocated, rounded up to the next power of two so a slowly growing
// batch size does not allocate on every batch, but never larger than maxSize.
func growBuffer(buf []byte, neededSize int, keep int, maxSize int) ([]byte, error) {
	if neededSize <= len(buf) {
		return buf, nil
	}
	if neededSize > maxSize {
		return buf, fmt.Errorf("batch needs %d bytes, more than the max %d",
			neededSize, maxSize)
	}
	size := 1
	for size < neededSize {
		size <<= 1
	}
	if size > maxSize {
		size = maxSize
	}
	newBuf := make([]byte, size)
	copy(newBuf, buf[:keep])
	return newBuf, nil
}
