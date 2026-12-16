package sim

import (
	"fmt"
	"io"
	"math/rand/v2"
	"time"
)

// Faults are what an edge does to the traffic crossing it.
type Faults struct {
	LatencyMs     int  `json:"latencyMs" yaml:"latencyMs,omitempty"`
	JitterMs      int  `json:"jitterMs" yaml:"jitterMs,omitempty"` // each delay varies by up to ± this much
	DropPct       int  `json:"dropPct" yaml:"dropPct,omitempty"`
	Partitioned   bool `json:"partitioned" yaml:"partitioned,omitempty"`
	BandwidthKBps int  `json:"bandwidthKBps" yaml:"bandwidthKBps,omitempty"` // 0 is unlimited
}

func (f Faults) check() error {
	switch {
	case f.LatencyMs < 0 || f.LatencyMs > 60000 || f.JitterMs < 0 || f.JitterMs > 60000:
		return fmt.Errorf("latency and jitter must be 0-60000 ms")
	case f.DropPct < 0 || f.DropPct > 100:
		return fmt.Errorf("drop must be 0-100%%")
	case f.BandwidthKBps < 0 || f.BandwidthKBps > 1_000_000:
		return fmt.Errorf("bandwidth must be 0 (unlimited) to 1000000 KB/s")
	}
	return nil
}

// delay is the latency for one message: the edge's latency, give or take its jitter, never negative.
func (f Faults) delay() time.Duration {
	ms := f.LatencyMs
	if f.JitterMs > 0 {
		ms += rand.IntN(2*f.JitterMs+1) - f.JitterMs
	}
	return time.Duration(max(ms, 0)) * time.Millisecond
}

// throttled caps writes at the edge's current bandwidth, re-read every chunk so changes apply mid-stream.
type throttled struct {
	w    io.Writer
	kbps func() int
}

func (t throttled) Write(p []byte) (int, error) {
	n := 0
	for len(p) > 0 {
		kb := t.kbps()
		chunk := len(p)
		if kb > 0 {
			chunk = min(chunk, max(kb*1024/10, 1)) // about 100 ms of budget per write
		}
		m, err := t.w.Write(p[:chunk])
		n += m
		if err != nil {
			return n, err
		}
		p = p[chunk:]
		if kb > 0 {
			time.Sleep(time.Duration(m) * time.Second / time.Duration(kb*1024))
		}
	}
	return n, nil
}
