// Package sim owns the lab: nodes, the edges between them, and the proxy on
// every edge that observes traffic and injects faults.
package sim

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Node struct {
	ID       string            `json:"id" yaml:"id"`
	Role     string            `json:"role,omitempty" yaml:"role,omitempty"`       // built-in workload: client, lb, web, postgres, redis
	Command  []string          `json:"command,omitempty" yaml:"command,omitempty"` // bring-your-own: process command or container args
	Image    string            `json:"image,omitempty" yaml:"image,omitempty"`     // bring-your-own Docker image
	Runtime  string            `json:"runtime" yaml:"runtime,omitempty"`           // "docker" or "process"; empty in YAML means the lab's default
	Env      map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	Volume   string            `json:"volume,omitempty" yaml:"volume,omitempty"`     // docker runtime: mount path of a named volume that survives kill and restart
	CPUs     float64           `json:"cpus,omitempty" yaml:"cpus,omitempty"`         // docker runtime: CPU limit, e.g. 0.5
	MemoryMB int               `json:"memoryMb,omitempty" yaml:"memoryMb,omitempty"` // docker runtime: memory limit
	X        float64           `json:"x" yaml:"x"`
	Y        float64           `json:"y" yaml:"y"`
	State    string            `json:"state" yaml:"-"`          // stopped, running, killed, exited
	Port     int               `json:"port,omitempty" yaml:"-"` // while running: where clients on this machine reach it (127.0.0.1:port)
}

// databases are built-in roles that run an official image (Docker only). Edges into them use the raw TCP proxy.
var databases = map[string]struct {
	image, port, volume string
	args                []string
	env                 map[string]string
}{
	"postgres": {image: "postgres:17-alpine", port: "5432", volume: "/var/lib/postgresql/data",
		env: map[string]string{"POSTGRES_PASSWORD": "nodelab"}}, // shortcut: fixed password; fine while everything binds to 127.0.0.1
	"redis": {image: "redis:7-alpine", port: "6379", volume: "/data",
		args: []string{"redis-server", "--appendonly", "yes"}}, // append-only file, so a kill loses nothing acknowledged
}

// VolumeName is the Docker volume holding a node's data.
func VolumeName(id string) string { return "nodelab-" + id }

type Edge struct {
	ID          string `json:"id" yaml:"-"`
	From        string `json:"from" yaml:"from"`
	To          string `json:"to" yaml:"to"`
	LatencyMs   int    `json:"latencyMs" yaml:"latencyMs,omitempty"`
	DropPct     int    `json:"dropPct" yaml:"dropPct,omitempty"`
	Partitioned bool   `json:"partitioned" yaml:"partitioned,omitempty"`
	TCP         bool   `json:"tcp,omitempty" yaml:"-"` // into a database: raw TCP proxy instead of HTTP
}

type State struct {
	Running        bool   `json:"running"`
	DefaultRuntime string `json:"defaultRuntime"`
	Nodes          []Node `json:"nodes"`
	Edges          []Edge `json:"edges"`
	Hosts          []Host `json:"hosts"`
}

// Event is pushed to subscribers: a full state snapshot or one proxied message.
type Event struct {
	Type   string    `json:"type"` // "state" or "msg"
	State  *State    `json:"state,omitempty"`
	Edge   string    `json:"edge,omitempty"`
	Method string    `json:"method,omitempty"`
	Path   string    `json:"path,omitempty"`
	Status int       `json:"status"` // 0 = dropped by a fault
	Ms     int64     `json:"ms"`
	Bytes  int64     `json:"bytes,omitempty"` // TCP edges: bytes both ways when a connection closes
	At     time.Time `json:"at,omitzero"`     // when a message finished
}

type Lab struct {
	WorkCmd        []string // process command for built-in roles; the role is appended
	Image          string   // Docker image for built-in roles
	AgentURL       string   // base URL nodes poll for live peers
	DefaultRuntime string

	mu      sync.Mutex
	running bool
	nodes   map[string]*Node
	edges   map[string]*Edge
	inst    map[string]*instance
	proxies map[string]io.Closer // *http.Server, or *tcpProxy for edges into databases
	ports   map[string]int       // edge ID -> proxy port
	logs    map[string]*logBuf
	hosts   map[string]*Host

	subMu   sync.Mutex
	subs    map[chan Event]struct{}
	history map[string][]Event // edge ID -> recent messages, guarded by subMu
}

type instance struct {
	port   int
	cmd    *exec.Cmd // process runtime
	name   string    // docker runtime: container name
	killed bool
}

const containerPort = "8080"

var validID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,40}$`)

func New(workCmd []string, image, agentURL, defaultRuntime string) *Lab {
	return &Lab{
		WorkCmd: workCmd, Image: image, AgentURL: agentURL, DefaultRuntime: defaultRuntime,
		nodes: map[string]*Node{}, edges: map[string]*Edge{}, inst: map[string]*instance{},
		proxies: map[string]io.Closer{}, ports: map[string]int{}, logs: map[string]*logBuf{}, hosts: map[string]*Host{}, subs: map[chan Event]struct{}{}, history: map[string][]Event{},
	}
}

// Logs returns the recent output of a node, including earlier runs.
func (l *Lab) Logs(id string) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.nodes[id] == nil {
		return "", fmt.Errorf("no node %q", id)
	}
	if lb := l.logs[id]; lb != nil {
		return lb.String(), nil
	}
	return "", nil
}

// Subscribe returns a channel of events. Slow readers miss events rather than stall the lab.
func (l *Lab) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, 1024)
	l.subMu.Lock()
	l.subs[ch] = struct{}{}
	l.subMu.Unlock()
	return ch, func() { l.subMu.Lock(); delete(l.subs, ch); l.subMu.Unlock() }
}

func (l *Lab) emit(e Event) {
	l.subMu.Lock()
	defer l.subMu.Unlock()
	if e.Type == "msg" {
		e.At = time.Now()
		l.record(e)
	}
	for ch := range l.subs {
		select {
		case ch <- e:
		default: // shortcut: a full buffer drops events, including state; upgrade to per-client coalescing if UIs go stale
		}
	}
}

func (l *Lab) State() *State {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.snapshotLocked()
}

func (l *Lab) snapshotLocked() *State {
	s := &State{Running: l.running, DefaultRuntime: l.DefaultRuntime, Nodes: []Node{}, Edges: []Edge{}, Hosts: l.hostsLocked()}
	for _, n := range l.nodes {
		s.Nodes = append(s.Nodes, *n)
	}
	for _, e := range l.edges {
		s.Edges = append(s.Edges, *e)
	}
	slices.SortFunc(s.Nodes, func(a, b Node) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(s.Edges, func(a, b Edge) int { return cmp.Compare(a.ID, b.ID) })
	return s
}

func (l *Lab) changedLocked() { l.emit(Event{Type: "state", State: l.snapshotLocked()}) }

func (l *Lab) AddNode(n Node) error {
	if !validID.MatchString(n.ID) {
		return fmt.Errorf("node id must be 1-40 letters, digits, - or _")
	}
	if err := l.check(&n); err != nil {
		return err
	}
	n.Port = 0
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.nodes[n.ID] != nil {
		return fmt.Errorf("node %q already exists", n.ID)
	}
	n.State = "stopped"
	l.nodes[n.ID] = &n
	if l.running {
		if err := l.startNodeLocked(&n); err != nil {
			return err
		}
	}
	l.changedLocked()
	return nil
}

// UpdateNode changes a node's command, image, env and resource limits. A running node restarts with them.
func (l *Lab) UpdateNode(id string, u Node) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	old := l.nodes[id]
	if old == nil {
		return fmt.Errorf("no node %q", id)
	}
	n := *old
	n.Command, n.Image, n.Env, n.CPUs, n.MemoryMB = u.Command, u.Image, u.Env, u.CPUs, u.MemoryMB
	if err := l.check(&n); err != nil {
		return err
	}
	*old = n
	if in := l.inst[id]; in != nil {
		delete(l.inst, id)
		kill(in)
		if err := l.startNodeLocked(old); err != nil {
			old.State, old.Port = "exited", 0
			l.changedLocked()
			return err
		}
	}
	l.changedLocked()
	return nil
}

// check fills in defaults and rejects settings the node's runtime can't honour.
func (l *Lab) check(n *Node) error {
	db, isDB := databases[n.Role]
	if n.Runtime == "" {
		n.Runtime = l.DefaultRuntime
		if isDB {
			n.Runtime = "docker"
		}
	}
	if isDB && n.Volume == "" {
		n.Volume = db.volume
	}
	switch {
	case isDB && (n.Runtime != "docker" || n.Image != "" || len(n.Command) > 0):
		return fmt.Errorf("%s runs only as its official Docker image; leave runtime, image and command empty", n.Role)
	case n.Runtime != "docker" && n.Runtime != "process":
		return fmt.Errorf("runtime must be docker or process")
	case n.Role == "" && n.Image == "" && len(n.Command) == 0:
		return fmt.Errorf("node needs a role, an image, or a command")
	case n.Runtime == "process" && n.Image != "":
		return fmt.Errorf("image needs the docker runtime")
	case n.Volume != "" && n.Runtime != "docker":
		return fmt.Errorf("a volume needs the docker runtime")
	case n.Volume != "" && !strings.HasPrefix(n.Volume, "/"):
		return fmt.Errorf("volume must be an absolute path inside the container, like /data")
	case (n.CPUs != 0 || n.MemoryMB != 0) && n.Runtime != "docker":
		return fmt.Errorf("CPU and memory limits need the docker runtime")
	case n.CPUs < 0 || n.MemoryMB < 0:
		return fmt.Errorf("limits can't be negative")
	case n.MemoryMB > 0 && n.MemoryMB < 6:
		return fmt.Errorf("Docker needs at least 6 MB of memory")
	}
	return nil
}

func (l *Lab) MoveNode(id string, x, y float64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.nodes[id]
	if n == nil {
		return fmt.Errorf("no node %q", id)
	}
	n.X, n.Y = x, y
	l.changedLocked()
	return nil
}

// DeleteNode removes a node and its edges. Its data volume is kept unless removeVolume is set,
// so a node re-added under the same ID gets its data back.
func (l *Lab) DeleteNode(id string, removeVolume bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.nodes[id]
	if n == nil {
		return fmt.Errorf("no node %q", id)
	}
	if in := l.inst[id]; in != nil {
		delete(l.inst, id)
		kill(in)
	}
	for eid, e := range l.edges {
		if e.From == id || e.To == id {
			l.deleteEdgeLocked(eid)
		}
	}
	delete(l.nodes, id)
	delete(l.logs, id)
	l.changedLocked()
	if removeVolume && n.Volume != "" {
		exec.Command("docker", "rm", "-f", "nodelab-"+id).Run() // the volume can't go while a container still uses it
		// A killed --rm container may still be mid-removal ("removal already in progress"), so retry briefly.
		for try := 0; ; try++ {
			out, err := exec.Command("docker", "volume", "rm", VolumeName(id)).CombinedOutput()
			if err == nil {
				break
			}
			if !strings.Contains(string(out), "in use") || try == 20 {
				return fmt.Errorf("node deleted, but removing volume %s failed: %s", VolumeName(id), strings.TrimSpace(string(out)))
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	return nil
}

func (l *Lab) AddEdge(from, to string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.nodes[from] == nil || l.nodes[to] == nil || from == to {
		return fmt.Errorf("edge needs two different existing nodes")
	}
	_, intoDB := databases[l.nodes[to].Role]
	e := &Edge{ID: from + "__" + to, From: from, To: to, TCP: intoDB}
	if l.edges[e.ID] != nil {
		return fmt.Errorf("edge %s already exists", e.ID)
	}
	l.edges[e.ID] = e
	if l.running {
		if err := l.startProxyLocked(e); err != nil {
			delete(l.edges, e.ID)
			return err
		}
	}
	l.changedLocked()
	return nil
}

func (l *Lab) SetFaults(id string, latencyMs, dropPct int, partitioned bool) error {
	if latencyMs < 0 || latencyMs > 60000 || dropPct < 0 || dropPct > 100 {
		return fmt.Errorf("latency must be 0-60000 ms and drop 0-100%%")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.edges[id]
	if e == nil {
		return fmt.Errorf("no edge %q", id)
	}
	e.LatencyMs, e.DropPct, e.Partitioned = latencyMs, dropPct, partitioned
	if p, ok := l.proxies[id].(*tcpProxy); ok && partitioned {
		p.cutAll()
	}
	l.changedLocked()
	return nil
}

func (l *Lab) DeleteEdge(id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.edges[id] == nil {
		return fmt.Errorf("no edge %q", id)
	}
	l.deleteEdgeLocked(id)
	l.changedLocked()
	return nil
}

func (l *Lab) deleteEdgeLocked(id string) {
	if srv := l.proxies[id]; srv != nil {
		srv.Close()
	}
	delete(l.proxies, id)
	delete(l.ports, id)
	delete(l.edges, id)
}

// Start brings up every proxy, then every node, targets before the nodes that call them.
func (l *Lab) Start() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running {
		return nil
	}
	l.running = true
	for _, e := range l.edges {
		if err := l.startProxyLocked(e); err != nil {
			l.stopLocked()
			return err
		}
	}
	for _, id := range l.startOrderLocked() {
		if err := l.startNodeLocked(l.nodes[id]); err != nil {
			l.stopLocked()
			l.changedLocked()
			return fmt.Errorf("start %s: %w", id, err)
		}
	}
	l.changedLocked()
	return nil
}

func (l *Lab) Stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stopLocked()
	l.changedLocked()
}

func (l *Lab) stopLocked() {
	for id, in := range l.inst {
		delete(l.inst, id) // removed first so the exit watcher ignores it
		kill(in)
	}
	for id := range l.proxies {
		l.proxies[id].Close()
		delete(l.proxies, id)
		delete(l.ports, id)
	}
	for _, n := range l.nodes {
		n.State, n.Port = "stopped", 0
	}
	l.running = false
}

// Kill stops a node abruptly (SIGKILL / docker kill), mid-request if it has one.
func (l *Lab) Kill(id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	in := l.inst[id]
	if in == nil {
		return fmt.Errorf("node %q is not running", id)
	}
	in.killed = true
	kill(in)
	return nil
}

func (l *Lab) Restart(id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.nodes[id]
	if n == nil || !l.running {
		return fmt.Errorf("start the simulation first")
	}
	if in := l.inst[id]; in != nil {
		delete(l.inst, id)
		kill(in)
	}
	if err := l.startNodeLocked(n); err != nil {
		return err
	}
	l.changedLocked()
	return nil
}

// Peers returns the proxy address of every node id calls, as id -> host:port.
func (l *Lab) Peers(id string) map[string]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.nodes[id]
	if n == nil {
		return map[string]string{}
	}
	return l.peersLocked(n)
}

func (l *Lab) peersLocked(n *Node) map[string]string {
	host := "127.0.0.1"
	if n.Runtime == "docker" {
		host = "host.docker.internal"
	}
	m := map[string]string{}
	for _, e := range l.edges {
		if p := l.ports[e.ID]; e.From == n.ID && p != 0 {
			m[e.To] = net.JoinHostPort(host, strconv.Itoa(p))
		}
	}
	return m
}

// startOrderLocked orders nodes so each starts after the nodes it calls; cycles go last.
func (l *Lab) startOrderLocked() []string {
	waiting := map[string]int{}
	callers := map[string][]string{}
	for id := range l.nodes {
		waiting[id] = 0
	}
	for _, e := range l.edges {
		waiting[e.From]++
		callers[e.To] = append(callers[e.To], e.From)
	}
	var ready, order []string
	for id, w := range waiting {
		if w == 0 {
			ready = append(ready, id)
		}
	}
	for len(ready) > 0 {
		slices.Sort(ready)
		id := ready[0]
		ready = ready[1:]
		order = append(order, id)
		delete(waiting, id)
		for _, c := range callers[id] {
			if waiting[c]--; waiting[c] == 0 {
				ready = append(ready, c)
			}
		}
	}
	rest := slices.Sorted(func(yield func(string) bool) {
		for id := range waiting {
			if !yield(id) {
				return
			}
		}
	})
	return append(order, rest...)
}

func (l *Lab) startNodeLocked(n *Node) error {
	var peers []string
	for id, addr := range l.peersLocked(n) {
		peers = append(peers, id+"="+addr)
	}
	slices.Sort(peers)
	agent := l.AgentURL
	if n.Runtime == "docker" {
		agent = strings.Replace(agent, "127.0.0.1", "host.docker.internal", 1)
	}
	env := map[string]string{"NODELAB_NODE_ID": n.ID, "NODELAB_PEERS": strings.Join(peers, ","), "NODELAB_AGENT": agent}
	for k, v := range n.Env {
		env[k] = v
	}

	lb := l.logs[n.ID]
	if lb == nil {
		lb = &logBuf{}
		l.logs[n.ID] = lb
	}
	fmt.Fprintf(lb, "--- started %s ---\n", time.Now().Format("15:04:05"))

	in := &instance{}
	if n.Runtime == "process" {
		port, err := freePort()
		if err != nil {
			return err
		}
		in.port = port
		env["NODELAB_PORT"] = strconv.Itoa(port)
		env["NODELAB_LISTEN"] = "127.0.0.1:" + strconv.Itoa(port)
		args := n.Command
		if len(args) == 0 {
			args = append(slices.Clone(l.WorkCmd), n.Role)
		}
		in.cmd = exec.Command(args[0], args[1:]...)
		in.cmd.Env = os.Environ()
		for k, v := range env {
			in.cmd.Env = append(in.cmd.Env, k+"="+v)
		}
		in.cmd.Stdout, in.cmd.Stderr = lb, lb
		if err := in.cmd.Start(); err != nil {
			return err
		}
		go func() { in.cmd.Wait(); l.exited(n.ID, in) }()
	} else {
		in.name = "nodelab-" + n.ID
		image, cmdArgs, cport := n.Image, n.Command, containerPort
		if image == "" {
			image, cmdArgs = l.Image, []string{"work", n.Role}
		}
		if db, ok := databases[n.Role]; ok {
			image, cmdArgs, cport = db.image, db.args, db.port
			for k, v := range db.env {
				if _, set := n.Env[k]; !set {
					env[k] = v
				}
			}
		}
		env["NODELAB_PORT"] = cport
		env["NODELAB_LISTEN"] = "0.0.0.0:" + cport
		exec.Command("docker", "rm", "-f", in.name).Run() // clear a leftover from a crash or a restart
		args := []string{"run", "-d", "--rm", "--name", in.name, "-p", "127.0.0.1::" + cport}
		if n.Volume != "" {
			args = append(args, "-v", VolumeName(n.ID)+":"+n.Volume) // Docker creates the volume on first use
		}
		if n.CPUs > 0 {
			args = append(args, "--cpus", strconv.FormatFloat(n.CPUs, 'f', -1, 64))
		}
		if n.MemoryMB > 0 {
			args = append(args, "--memory", strconv.Itoa(n.MemoryMB)+"m")
		}
		for k, v := range env {
			args = append(args, "-e", k+"="+v)
		}
		args = append(append(args, image), cmdArgs...)
		// shortcut: docker calls run under the lab lock, so the API waits ~1s per container start; move off-lock if it gets sluggish
		if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
			return fmt.Errorf("docker run: %s", strings.TrimSpace(string(out)))
		}
		out, err := exec.Command("docker", "port", in.name, cport).Output()
		if err != nil {
			return fmt.Errorf("docker port: %w", err)
		}
		line := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0]) // e.g. 127.0.0.1:54321
		if in.port, err = strconv.Atoi(line[strings.LastIndex(line, ":")+1:]); err != nil {
			return fmt.Errorf("docker port output %q: %w", line, err)
		}
		// shortcut: a container that exits within milliseconds is removed (--rm) before this attaches, so its output is lost
		follow := exec.Command("docker", "logs", "-f", in.name)
		follow.Stdout, follow.Stderr = lb, lb
		if follow.Start() == nil {
			go follow.Wait() // ends when the container goes away
		}
		go func() { exec.Command("docker", "wait", in.name).Run(); l.exited(n.ID, in) }()
	}
	l.inst[n.ID] = in
	n.State, n.Port = "running", in.port
	return nil
}

func (l *Lab) exited(id string, in *instance) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inst[id] != in {
		return // replaced by a restart, or the lab was stopped
	}
	delete(l.inst, id)
	if n := l.nodes[id]; n != nil {
		n.State, n.Port = "exited", 0
		if in.killed {
			n.State = "killed"
		}
		if lb := l.logs[id]; lb != nil {
			fmt.Fprintf(lb, "--- %s %s ---\n", n.State, time.Now().Format("15:04:05"))
		}
	}
	l.changedLocked()
}

func kill(in *instance) {
	if in.cmd != nil {
		in.cmd.Process.Kill()
	} else {
		exec.Command("docker", "kill", in.name).Run()
	}
}

func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

// startProxyLocked listens for e.From's calls to e.To, applies e's faults, and reports each message.
// shortcut: HTTP only, which every built-in workload speaks; raw TCP edges come with bring-your-own protocols.
func (l *Lab) startProxyLocked(e *Edge) error {
	ln, err := net.Listen("tcp", "127.0.0.1:0") // shortcut: loopback only; M4 binds the LAN for cross-host edges
	if err != nil {
		return err
	}
	id, to := e.ID, e.To
	l.ports[id] = ln.Addr().(*net.TCPAddr).Port
	if e.TCP {
		p := newTCPProxy(ln)
		l.proxies[id] = p
		go l.serveTCP(p, id, to)
		return nil
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		latency, drop, partitioned, port := l.edgeNow(id, to)
		time.Sleep(latency)
		if partitioned || rand.IntN(100) < drop {
			l.report(id, r, 0, start)
			// shortcut: a real partition blackholes packets; resetting the connection fails fast and keeps the demo snappy
			if c, _, err := http.NewResponseController(w).Hijack(); err == nil {
				c.Close()
			}
			return
		}
		if port == 0 {
			l.report(id, r, http.StatusBadGateway, start)
			http.Error(w, "node is down", http.StatusBadGateway)
			return
		}
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		target := &url.URL{Scheme: "http", Host: net.JoinHostPort("127.0.0.1", strconv.Itoa(port))}
		(&httputil.ReverseProxy{
			Rewrite:      func(pr *httputil.ProxyRequest) { pr.SetURL(target); pr.Out.Host = pr.In.Host },
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusBadGateway) },
		}).ServeHTTP(sw, r)
		l.report(id, r, sw.status, start)
	})}
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintf(os.Stderr, "proxy %s: %v\n", id, err)
		}
	}()
	l.proxies[id] = srv
	return nil
}

// edgeNow reads an edge's current faults and the port its target listens on (0 if down).
func (l *Lab) edgeNow(id, to string) (latency time.Duration, drop int, partitioned bool, port int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.edges[id]; e != nil {
		latency, drop, partitioned = time.Duration(e.LatencyMs)*time.Millisecond, e.DropPct, e.Partitioned
	}
	if in := l.inst[to]; in != nil {
		port = in.port
	}
	return
}

func (l *Lab) report(edge string, r *http.Request, status int, start time.Time) {
	l.emit(Event{Type: "msg", Edge: edge, Method: r.Method, Path: r.URL.Path, Status: status, Ms: time.Since(start).Milliseconds()})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) { w.status = code; w.ResponseWriter.WriteHeader(code) }
