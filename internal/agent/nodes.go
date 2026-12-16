package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync"

	"github.com/Jmarquez03/nodelab/internal/sim"
)

// runner keeps this machine's nodes matching the server's latest heartbeat reply.
type runner struct {
	workCmd  []string
	peersURL string // NODELAB_AGENT for local nodes: the server's API is loopback-only, so the agent answers /api/peers
	srv      *http.Server

	mu       sync.Mutex
	nodes    map[string]*running
	finished map[string]int // id -> newest gen that exited, so it isn't started again
	done     []sim.NodeStatus
	peers    map[string]map[string]string
}

type running struct {
	gen  int
	proc *sim.Proc
	out  *capBuf
}

func newRunner(workCmd []string) (*runner, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	r := &runner{workCmd: workCmd, peersURL: "http://" + ln.Addr().String(),
		nodes: map[string]*running{}, finished: map[string]int{}, peers: map[string]map[string]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/peers", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		p := r.peers[req.URL.Query().Get("node")]
		r.mu.Unlock()
		if p == nil {
			p = map[string]string{}
		}
		json.NewEncoder(w).Encode(p)
	})
	r.srv = &http.Server{Handler: mux}
	go r.srv.Serve(ln)
	return r, nil
}

// reconcile stops nodes the server no longer wants (or wants restarted) and starts the missing ones.
func (r *runner) reconcile(specs []sim.Spec) {
	r.mu.Lock()
	want := map[string]sim.Spec{}
	for _, s := range specs {
		want[s.ID] = s
		r.peers[s.ID] = s.Peers
	}
	var stop []*sim.Proc
	for id, n := range r.nodes {
		if s, ok := want[id]; !ok || s.Gen != n.gen {
			delete(r.nodes, id)
			stop = append(stop, n.proc)
		}
	}
	for id := range r.peers {
		if _, ok := want[id]; !ok {
			delete(r.peers, id)
		}
	}
	r.mu.Unlock()
	for _, p := range stop {
		p.Kill() // its exit is reported with its own gen; the server ignores it if it moved on
	}

	for _, s := range specs {
		r.mu.Lock()
		if r.nodes[s.ID] != nil || r.finished[s.ID] >= s.Gen {
			r.mu.Unlock()
			continue
		}
		n := &running{gen: s.Gen, out: &capBuf{}}
		r.nodes[s.ID] = n
		r.mu.Unlock()
		s.Env["NODELAB_AGENT"] = r.peersURL
		p, err := sim.Launch(s, r.workCmd, n.out, func() { r.exited(s.ID, n) })
		r.mu.Lock()
		if err != nil {
			fmt.Fprintf(n.out, "start failed: %v\n", err)
			r.exitedLocked(s.ID, n)
		} else {
			n.proc = p
		}
		r.mu.Unlock()
	}
}

func (r *runner) exited(id string, n *running) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.exitedLocked(id, n)
}

func (r *runner) exitedLocked(id string, n *running) {
	if r.nodes[id] == n {
		delete(r.nodes, id)
	}
	r.finished[id] = max(r.finished[id], n.gen)
	r.done = append(r.done, sim.NodeStatus{ID: id, Gen: n.gen, Exited: true, Log: n.out.drain()})
}

// report describes every node for the next heartbeat. The server has seen the first k exits once ack(k) runs.
func (r *runner) report() (s []sim.NodeStatus, k int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, n := range r.nodes {
		if n.proc != nil {
			// shortcut: output drained into a heartbeat that fails is lost; keep it until acked if gaps matter
			s = append(s, sim.NodeStatus{ID: id, Gen: n.gen, Port: n.proc.Port, Log: n.out.drain()})
		}
	}
	return append(s, r.done...), len(r.done)
}

func (r *runner) ack(k int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.done = r.done[k:]
}

func (r *runner) stopAll() {
	r.mu.Lock()
	var stop []*sim.Proc
	for id, n := range r.nodes {
		if n.proc != nil {
			stop = append(stop, n.proc)
		}
		delete(r.nodes, id)
	}
	r.mu.Unlock()
	for _, p := range stop {
		p.Kill()
	}
	r.srv.Close()
}

// capBuf collects a node's output between heartbeats.
type capBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (c *capBuf) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.b.Len() < 256<<10 { // shortcut: a node printing >256 KB/s loses the excess while it waits for a heartbeat
		c.b.Write(p)
	}
	return len(p), nil
}

func (c *capBuf) drain() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.b.String()
	c.b.Reset()
	return s
}
