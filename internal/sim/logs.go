package sim

import (
	"bytes"
	"sync"
)

const logCap = 64 << 10 // bytes of output kept per node

// logBuf keeps the tail of one node's stdout and stderr, across restarts.
type logBuf struct {
	mu sync.Mutex
	b  []byte
}

func (lb *logBuf) Write(p []byte) (int, error) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	lb.b = append(lb.b, p...)
	if over := len(lb.b) - logCap; over > 0 {
		cut := over
		if i := bytes.IndexByte(lb.b[cut:], '\n'); i >= 0 {
			cut += i + 1 // drop whole lines only
		}
		lb.b = append([]byte(nil), lb.b[cut:]...) // copy so the old backing array can be freed
	}
	return len(p), nil
}

func (lb *logBuf) String() string {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	return string(lb.b)
}
