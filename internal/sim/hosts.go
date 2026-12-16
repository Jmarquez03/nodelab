package sim

import (
	"cmp"
	"fmt"
	"regexp"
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

	via string // this machine's address as the agent dialed it; remote nodes reach proxies there
}

// SetLocalHost registers the machine the server runs on. It never goes lost.
func (l *Lab) SetLocalHost(h Host) {
	l.mu.Lock()
	defer l.mu.Unlock()
	h.Local, h.Lost = true, false
	l.hosts[h.Name] = &h
	l.changedLocked()
}

// NodeStatus is an agent's report on one node it runs.
type NodeStatus struct {
	ID     string `json:"id"`
	Gen    int    `json:"gen"`
	Port   int    `json:"port,omitempty"`   // set once it listens
	Exited bool   `json:"exited,omitempty"` // it stopped (crashed, killed, or failed to start)
	Log    string `json:"log,omitempty"`    // output since the last report
}

var validHost = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,63}$`)

// Heartbeat records that an agent is alive and applies its node reports. via is this machine's address on the
// agent's connection. It returns the nodes the agent should be running. Joining, recovering or changing announces new state.
func (l *Lab) Heartbeat(h Host, via string, nodes []NodeStatus) ([]Spec, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !validHost.MatchString(h.Name) {
		return nil, fmt.Errorf("host name must be 1-63 letters, digits, ., - or _")
	}
	h.Local, h.Lost, h.LastSeen, h.via = false, false, time.Now(), via
	old := l.hosts[h.Name]
	if old != nil && old.Local {
		return nil, fmt.Errorf("%q is the server's own machine; start the agent with --name", h.Name)
	}
	l.hosts[h.Name] = &h
	if old != nil && old.Lost && l.running {
		for _, n := range l.nodes {
			if n.State == "lost" && l.remoteLocked(n) == h.Name {
				l.startNodeLocked(n) // can't fail: the host is connected and the start is queued for this reply
			}
		}
	}
	changed := old == nil || old.Lost || old.Addr != h.Addr || old.CPUs != h.CPUs || old.MemMB != h.MemMB || old.Docker != h.Docker
	for _, s := range nodes {
		n, in := l.nodes[s.ID], l.inst[s.ID]
		if n == nil || l.remoteLocked(n) != h.Name {
			continue
		}
		if s.Log != "" {
			if l.logs[s.ID] == nil {
				l.logs[s.ID] = &logBuf{}
			}
			l.logs[s.ID].Write([]byte(s.Log))
		}
		if in == nil || in.host != h.Name || in.gen != s.Gen {
			continue // an older run, or one the lab already stopped
		}
		switch {
		case s.Exited:
			changed = l.exitedLocked(s.ID, in) || changed
		case s.Port != 0 && in.port == 0:
			in.port, n.State, n.Port = s.Port, "running", s.Port
			changed = true
		}
	}
	if changed {
		l.changedLocked()
	}
	var specs []Spec
	for id, in := range l.inst {
		if in.host == h.Name && !in.killed {
			specs = append(specs, l.specLocked(l.nodes[id], in.gen))
		}
	}
	return specs, nil
}

// SweepHosts marks agents silent for longer than maxAge as lost, and their nodes with them: proxies to those
// nodes then fail like any dead node, so callers fail over.
func (l *Lab) SweepHosts(maxAge time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	changed := false
	for _, h := range l.hosts {
		if !h.Local && !h.Lost && time.Since(h.LastSeen) > maxAge {
			h.Lost, changed = true, true
			for id, in := range l.inst {
				if in.host == h.Name {
					delete(l.inst, id) // the agent stops it when it reconnects, since its gen is no longer wanted
					l.nodes[id].State, l.nodes[id].Port = "lost", 0
					fmt.Fprintf(l.logs[id], "--- lost with %s %s ---\n", h.Name, time.Now().Format("15:04:05"))
				}
			}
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

// SetHost moves a node to another machine ("" or the server's name for this one). A running lab restarts it there.
// Data in a volume stays on the old machine.
func (l *Lab) SetHost(id, host string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.nodes[id]
	if n == nil {
		return fmt.Errorf("no node %q", id)
	}
	if h := l.hosts[host]; host != "" && h == nil {
		return fmt.Errorf("no host %q; list_hosts shows the machines that joined", host)
	} else if h != nil && h.Local {
		host = ""
	}
	if n.Host == host {
		return nil
	}
	n.Host = host
	if l.running {
		for _, e := range l.edges {
			if e.From == id { // its outgoing proxies listen on loopback or the LAN depending on where it runs
				if p := l.proxies[e.ID]; p != nil {
					p.Close()
					delete(l.proxies, e.ID)
					delete(l.ports, e.ID)
				}
				if err := l.startProxyLocked(e); err != nil {
					return err
				}
			}
		}
		if in := l.inst[id]; in != nil {
			delete(l.inst, id)
			kill(in)
		}
		if err := l.startNodeLocked(n); err != nil {
			n.State, n.Port = "exited", 0
			l.changedLocked()
			return err
		}
	}
	l.changedLocked()
	return nil
}
