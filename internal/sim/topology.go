package sim

import (
	"bytes"
	"fmt"

	"go.yaml.in/yaml/v3"
)

// Topology is a lab's design without its runtime state: what *.nodelab.yaml files hold.
type Topology struct {
	Description string `yaml:"description,omitempty"`
	Nodes       []Node `yaml:"nodes"`
	Edges       []Edge `yaml:"edges,omitempty"`
}

// ParseTopology reads YAML and rejects unknown fields, so a typo fails loudly instead of being ignored.
func ParseTopology(b []byte) (Topology, error) {
	var t Topology
	d := yaml.NewDecoder(bytes.NewReader(b))
	d.KnownFields(true)
	if err := d.Decode(&t); err != nil {
		return t, fmt.Errorf("topology: %w", err)
	}
	return t, nil
}

// YAML writes t with 2-space indents. The encoder quotes the key "y" (YAML 1.1 read a bare y as "yes"); both forms load.
func (t Topology) YAML() []byte {
	var b bytes.Buffer
	b.WriteString("# nodelab topology; load it with Open in the nodelab UI, or: nodelab server <this file>\n")
	e := yaml.NewEncoder(&b)
	e.SetIndent(2)
	e.Encode(t) // plain structs of strings and numbers can't fail to encode
	return b.Bytes()
}

func (l *Lab) Export() Topology {
	s := l.State()
	return Topology{Nodes: s.Nodes, Edges: s.Edges}
}

// Load replaces the whole lab with t. The lab is stopped first. t is built in a scratch lab
// with the usual checks, so an invalid topology leaves the current lab untouched.
// Data volumes are kept: a loaded node with the same ID gets its data back.
func (l *Lab) Load(t Topology) error {
	scratch := New(l.WorkCmd, l.Image, l.AgentURL, l.DefaultRuntime)
	for _, n := range t.Nodes {
		if err := scratch.AddNode(n); err != nil {
			return fmt.Errorf("node %q: %w", n.ID, err)
		}
	}
	for _, e := range t.Edges {
		if err := scratch.AddEdge(e.From, e.To); err != nil {
			return fmt.Errorf("edge %s -> %s: %w", e.From, e.To, err)
		}
		if err := scratch.SetFaults(e.From+"__"+e.To, e.LatencyMs, e.DropPct, e.Partitioned); err != nil {
			return fmt.Errorf("edge %s -> %s: %w", e.From, e.To, err)
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stopLocked()
	l.nodes, l.edges, l.logs = scratch.nodes, scratch.edges, map[string]*logBuf{}
	l.changedLocked()
	return nil
}
