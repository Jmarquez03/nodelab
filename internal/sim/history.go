package sim

import (
	"fmt"
	"slices"
	"time"
)

// Recent messages are kept per edge, so API clients (MCP) can read traffic without watching the stream.
const (
	historyWindow = 60 * time.Second
	historyMax    = 500 // per edge
	metricsWindow = 10 * time.Second
)

// record keeps a message in its edge's history. Called by emit, under subMu.
func (l *Lab) record(e Event) {
	h := append(l.history[e.Edge], e)
	cut := 0
	for cut < len(h) && (len(h)-cut > historyMax || e.At.Sub(h[cut].At) > historyWindow) {
		cut++
	}
	l.history[e.Edge] = h[cut:]
}

func (l *Lab) recent(edge string, window time.Duration) []Event {
	l.subMu.Lock()
	defer l.subMu.Unlock()
	var out []Event
	for _, e := range l.history[edge] {
		if time.Since(e.At) <= window {
			out = append(out, e)
		}
	}
	return out
}

// Messages returns an edge's latest messages from the last minute, newest first.
func (l *Lab) Messages(edge string, limit int) ([]Event, error) {
	l.mu.Lock()
	_, ok := l.edges[edge]
	l.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no edge %q (edge ids look like from__to)", edge)
	}
	msgs := l.recent(edge, historyWindow)
	slices.Reverse(msgs)
	if limit > 0 && len(msgs) > limit {
		msgs = msgs[:limit]
	}
	return msgs, nil
}

// Traffic summarises messages on a set of edges. For TCP edges a message is a connection attempt.
type Traffic struct {
	Messages int     `json:"messages"`
	PerSec   float64 `json:"perSec"`
	ErrorPct int     `json:"errorPct"`        // failed or dropped
	P50Ms    int64   `json:"p50Ms,omitempty"` // HTTP edges only
	P99Ms    int64   `json:"p99Ms,omitempty"`
}

type Metrics struct {
	Node   string  `json:"node"`
	State  string  `json:"state"`
	Window string  `json:"window"`
	In     Traffic `json:"in"`  // messages into the node
	Out    Traffic `json:"out"` // messages it sends
	CPU    string  `json:"cpu,omitempty"`
	Memory string  `json:"memory,omitempty"`
}

// Metrics reports a node's traffic over the last 10 s, and its container's CPU and memory if it runs in Docker.
func (l *Lab) Metrics(id string) (Metrics, error) {
	l.mu.Lock()
	n := l.nodes[id]
	if n == nil {
		l.mu.Unlock()
		return Metrics{}, fmt.Errorf("no node %q", id)
	}
	m := Metrics{Node: id, State: n.State, Window: metricsWindow.String()}
	var in, out []*Edge
	for _, e := range l.edges {
		if e.To == id {
			in = append(in, e)
		}
		if e.From == id {
			out = append(out, e)
		}
	}
	l.mu.Unlock()
	m.In, m.Out = l.traffic(in), l.traffic(out)
	if s, err := l.Stats(id); err == nil {
		m.CPU, m.Memory = s.CPU, s.Memory
	}
	return m, nil
}

func (l *Lab) traffic(edges []*Edge) Traffic {
	var t Traffic
	var ms []int64
	failed := 0
	for _, e := range edges {
		for _, m := range l.recent(e.ID, metricsWindow) {
			if m.Method == "TCP" && m.Path != "connect" {
				continue // a close event belongs to a connection already counted
			}
			t.Messages++
			if m.Status < 200 || m.Status >= 400 {
				failed++
			}
			if m.Method != "TCP" {
				ms = append(ms, m.Ms)
			}
		}
	}
	if t.Messages == 0 {
		return t
	}
	t.PerSec = float64(t.Messages) / metricsWindow.Seconds()
	t.ErrorPct = failed * 100 / t.Messages
	if len(ms) > 0 {
		slices.Sort(ms)
		t.P50Ms, t.P99Ms = ms[len(ms)/2], ms[min(len(ms)-1, len(ms)*99/100)]
	}
	return t
}
