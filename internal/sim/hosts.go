package sim

import (
	"cmp"
	"fmt"
	"slices"
	"time"
)

// Host is a machine that can run nodes: this one (Local) or a joined agent.
type Host struct {
	Name     string    `json:"name"`
	Addr     string    `json:"addr,omitempty"` // agent's IP as the server sees it
	CPUs     int       `json:"cpus"`
	MemMB    int       `json:"memMB"`
	Docker   bool      `json:"docker"`
	Local    bool      `json:"local,omitempty"`
	Lost     bool      `json:"lost,omitempty"`
	LastSeen time.Time `json:"lastSeen,omitzero"`
}

// SetLocalHost registers the machine the server runs on. It never goes lost.
func (l *Lab) SetLocalHost(h Host) {
	l.mu.Lock()
	defer l.mu.Unlock()
	h.Local, h.Lost = true, false
	l.hosts[h.Name] = &h
	l.changedLocked()
}

// Heartbeat records that an agent is alive. Joining, recovering or changing announces new state.
func (l *Lab) Heartbeat(h Host) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	h.Local, h.Lost, h.LastSeen = false, false, time.Now()
	old := l.hosts[h.Name]
	if old != nil && old.Local {
		return fmt.Errorf("%q is the server's own machine; start the agent with --name", h.Name)
	}
	l.hosts[h.Name] = &h
	if old == nil || old.Lost || old.Addr != h.Addr || old.CPUs != h.CPUs || old.MemMB != h.MemMB || old.Docker != h.Docker {
		l.changedLocked()
	}
	return nil
}

// SweepHosts marks agents silent for longer than maxAge as lost.
func (l *Lab) SweepHosts(maxAge time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	changed := false
	for _, h := range l.hosts {
		if !h.Local && !h.Lost && time.Since(h.LastSeen) > maxAge {
			h.Lost, changed = true, true
		}
	}
	if changed {
		l.changedLocked()
	}
}

func (l *Lab) Hosts() []Host {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.hostsLocked()
}

func (l *Lab) hostsLocked() []Host {
	hs := []Host{}
	for _, h := range l.hosts {
		hs = append(hs, *h)
	}
	slices.SortFunc(hs, func(a, b Host) int { return cmp.Compare(a.Name, b.Name) })
	return hs
}
