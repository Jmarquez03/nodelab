package sim

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Jmarquez03/nodelab/internal/work"
)

// The test binary doubles as the workload binary: `sim.test work <role>`.
func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == "work" {
		if err := work.Run(os.Args[2]); err != nil {
			log.Fatal(err)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

const testImage = "ghcr.io/jmarquez03/nodelab:latest"

// Real nodes: client -> lb -> web1, web2. Killing web1 must not fail any client
// request (the lb fails over), and partitioning client -> lb must drop everything.
func TestKillAndPartition(t *testing.T) {
	t.Run("process", func(t *testing.T) { testKillAndPartition(t, "process") })
	t.Run("docker", func(t *testing.T) {
		if exec.Command("docker", "image", "inspect", testImage).Run() != nil {
			t.Skip("Docker or the workload image is missing; build it with: docker build -t " + testImage + " .")
		}
		testKillAndPartition(t, "docker")
	})
}

func testKillAndPartition(t *testing.T, runtime string) {
	l := New([]string{os.Args[0], "work"}, testImage, "", runtime)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(l.Peers(r.URL.Query().Get("node")))
	}))
	defer ts.Close()
	l.AgentURL = ts.URL

	for _, n := range []Node{
		{ID: "client", Role: "client", Env: map[string]string{"RATE": "50"}},
		{ID: "lb", Role: "lb"}, {ID: "web1", Role: "web"}, {ID: "web2", Role: "web"},
	} {
		must(t, l.AddNode(n))
	}
	for _, e := range [][2]string{{"client", "lb"}, {"lb", "web1"}, {"lb", "web2"}} {
		must(t, l.AddEdge(e[0], e[1]))
	}
	ch, cancel := l.Subscribe()
	defer cancel()
	must(t, l.Start())
	defer l.Stop()

	seen := map[string]bool{}
	waitFor(t, ch, "both web nodes serve traffic", func(e Event) bool {
		if e.Status == 200 {
			seen[e.Edge] = true
		}
		return seen["lb__web1"] && seen["lb__web2"]
	})

	must(t, l.Kill("web1"))
	ok, web1Failed := 0, false
	waitFor(t, ch, "client keeps succeeding after web1 dies", func(e Event) bool {
		switch {
		case e.Edge == "client__lb" && e.Status != 200:
			t.Fatalf("client request failed with status %d after killing web1", e.Status)
		case e.Edge == "client__lb":
			ok++
		case e.Edge == "lb__web1" && e.Status != 200:
			web1Failed = true
		}
		return ok >= 30 && web1Failed
	})

	must(t, l.SetFaults("client__lb", Faults{Partitioned: true}))
	dropped := 0
	waitFor(t, ch, "partition drops client traffic", func(e Event) bool {
		if e.Edge == "client__lb" {
			if e.Status == 0 {
				dropped++
			} else {
				dropped = 0 // requests already past the fault check may still land
			}
		}
		return dropped >= 20
	})
}

// A container counts its own starts in a file on its volume. Restart and Kill must keep the file,
// its output must be captured across runs, and deleting with removeVolume must drop the data.
func TestDockerVolumeAndLogs(t *testing.T) {
	if exec.Command("docker", "image", "inspect", testImage).Run() != nil {
		t.Skip("Docker or the workload image is missing; build it with: docker build -t " + testImage + " .")
	}
	// a shell image built from the local workload image, so the test downloads nothing
	shImage := "nodelab-test-sh"
	build := exec.Command("docker", "build", "-q", "-t", shImage, "-")
	build.Stdin = strings.NewReader("FROM " + testImage + "\nENTRYPOINT [\"/bin/sh\", \"-c\"]\n")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build test image: %v\n%s", err, out)
	}
	const id = "volume-test"
	exec.Command("docker", "volume", "rm", "-f", VolumeName(id)).Run() // leftover from an aborted run
	t.Cleanup(func() {
		exec.Command("docker", "rm", "-f", "nodelab-"+id).Run()
		exec.Command("docker", "volume", "rm", "-f", VolumeName(id)).Run()
	})

	l := New(nil, testImage, "http://127.0.0.1:1", "docker")
	must(t, l.AddNode(Node{ID: id, Image: shImage, Volume: "/data",
		Command: []string{"echo run >> /data/starts; echo starts=$(wc -l < /data/starts); sleep 600"}}))
	must(t, l.Start())
	defer l.Stop()

	waitLogs := func(want string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			out, err := l.Logs(id)
			must(t, err)
			if strings.Contains(out, want) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("logs never showed %q; got:\n%s", want, out)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	waitLogs("starts=1")
	if s := l.State(); s.Nodes[0].Port == 0 {
		t.Fatal("running node reports no port")
	}
	must(t, l.Restart(id))
	waitLogs("starts=2")
	must(t, l.Kill(id))
	waitLogs("--- killed")
	must(t, l.Restart(id))
	waitLogs("starts=3") // the file survived a kill too

	must(t, l.DeleteNode(id, true))
	if exec.Command("docker", "volume", "inspect", VolumeName(id)).Run() == nil {
		t.Fatalf("volume %s still exists after delete with removeVolume", VolumeName(id))
	}
}

// Real Redis and Postgres behind the raw TCP proxy: data survives a kill, latency slows each
// command, a partition cuts open connections and refuses new ones, and Postgres answers through it.
func TestDockerDatabases(t *testing.T) {
	for _, img := range []string{testImage, databases["redis"].image, databases["postgres"].image} {
		if exec.Command("docker", "image", "inspect", img).Run() != nil {
			t.Skip("Docker or the image " + img + " is missing")
		}
	}
	for _, id := range []string{"test-redis", "test-pg"} {
		exec.Command("docker", "volume", "rm", "-f", VolumeName(id)).Run()
		t.Cleanup(func() {
			exec.Command("docker", "rm", "-f", "nodelab-"+id).Run()
			exec.Command("docker", "volume", "rm", "-f", VolumeName(id)).Run()
		})
	}
	l := New([]string{os.Args[0], "work"}, testImage, "http://127.0.0.1:1", "docker")
	must(t, l.AddNode(Node{ID: "app", Role: "web", Runtime: "process"})) // only here so the edges have a caller
	must(t, l.AddNode(Node{ID: "test-redis", Role: "redis"}))
	must(t, l.AddNode(Node{ID: "test-pg", Role: "postgres"}))
	must(t, l.AddEdge("app", "test-redis"))
	must(t, l.AddEdge("app", "test-pg"))
	if s := l.State(); !s.Edges[0].TCP || s.Nodes[1].Volume != "/var/lib/postgresql/data" {
		t.Fatalf("database edges must be TCP and get a default volume: %+v %+v", s.Edges, s.Nodes)
	}
	ch, cancel := l.Subscribe()
	defer cancel()
	must(t, l.Start())
	defer l.Stop()
	proxy := func(edge string) string {
		l.mu.Lock()
		defer l.mu.Unlock()
		return net.JoinHostPort("127.0.0.1", strconv.Itoa(l.ports[edge]))
	}

	// dialRedis retries until Redis answers PING through the proxy.
	dialRedis := func() (net.Conn, *bufio.Reader) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			if c, err := net.DialTimeout("tcp", proxy("app__test-redis"), time.Second); err == nil {
				r := bufio.NewReader(c)
				if reply, err := redis(c, r, "PING"); err == nil && reply == "PONG" {
					return c, r
				}
				c.Close()
			}
			if time.Now().After(deadline) {
				t.Fatal("redis never answered PING through the proxy")
			}
			time.Sleep(300 * time.Millisecond)
		}
	}
	c, r := dialRedis()
	if reply, err := redis(c, r, "SET", "k", "v1"); err != nil || reply != "OK" {
		t.Fatalf("SET: %q %v", reply, err)
	}

	must(t, l.SetFaults("app__test-redis", Faults{LatencyMs: 300}))
	start := time.Now()
	if _, err := redis(c, r, "PING"); err != nil || time.Since(start) < 300*time.Millisecond {
		t.Fatalf("PING with 300ms latency took %v (err %v)", time.Since(start), err)
	}
	must(t, l.SetFaults("app__test-redis", Faults{}))

	must(t, l.SetFaults("app__test-redis", Faults{Partitioned: true}))
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := r.ReadByte(); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("open connection survived a partition (err %v)", err)
	}
	if c2, err := net.DialTimeout("tcp", proxy("app__test-redis"), time.Second); err == nil {
		c2.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := c2.Read(make([]byte, 1)); errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal("new connection was not refused during the partition")
		}
		c2.Close()
	}
	must(t, l.SetFaults("app__test-redis", Faults{}))

	must(t, l.Kill("test-redis"))
	must(t, l.Restart("test-redis"))
	c, r = dialRedis()
	if reply, err := redis(c, r, "GET", "k"); err != nil || reply != "v1" {
		t.Fatalf("GET after kill and restart: %q %v (the volume should keep it)", reply, err)
	}
	c.Close()

	// Postgres answers an SSLRequest with one byte: 'N' (no SSL) or 'S'.
	deadline := time.Now().Add(30 * time.Second) // first start runs initdb
	for {
		if pc, err := net.DialTimeout("tcp", proxy("app__test-pg"), time.Second); err == nil {
			pc.Write([]byte{0, 0, 0, 8, 4, 210, 22, 47}) // length 8, code 80877103
			pc.SetReadDeadline(time.Now().Add(2 * time.Second))
			b := make([]byte, 1)
			_, err := pc.Read(b)
			pc.Close()
			if err == nil && (b[0] == 'N' || b[0] == 'S') {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("postgres never answered through the proxy")
		}
		time.Sleep(500 * time.Millisecond)
	}

	// The web node treats both databases as dependencies: it serves while they answer through
	// the proxies and fails while one is cut off. This runs its probe against the real servers.
	appStatus := func() int {
		var port int
		for _, n := range l.State().Nodes {
			if n.ID == "app" {
				port = n.Port
			}
		}
		resp, err := http.Get("http://127.0.0.1:" + strconv.Itoa(port) + "/work")
		if err != nil {
			return 0
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	waitStatus := func(want int, what string) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); appStatus() != want; time.Sleep(300 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("web node never answered %d %s (last %d)", want, what, appStatus())
			}
		}
	}
	waitStatus(200, "with Redis and Postgres up")
	must(t, l.SetFaults("app__test-redis", Faults{Partitioned: true}))
	waitStatus(503, "with Redis cut off")
	must(t, l.SetFaults("app__test-redis", Faults{}))
	waitStatus(200, "after the partition healed")

	waitFor(t, ch, "a TCP close event with bytes", func(e Event) bool {
		return e.Method == "TCP" && e.Path == "close" && e.Bytes > 0
	})
	must(t, l.DeleteNode("test-redis", true))
	must(t, l.DeleteNode("test-pg", true))
}

// redis sends one command in RESP and returns a simple or bulk string reply.
func redis(c net.Conn, r *bufio.Reader, args ...string) (string, error) {
	c.SetDeadline(time.Now().Add(5 * time.Second))
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := c.Write([]byte(b.String())); err != nil {
		return "", err
	}
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimRight(line, "\r\n")
	switch {
	case strings.HasPrefix(line, "+"):
		return line[1:], nil
	case strings.HasPrefix(line, "$-1"):
		return "", nil
	case strings.HasPrefix(line, "$"):
		body, err := r.ReadString('\n')
		return strings.TrimRight(body, "\r\n"), err
	}
	return "", fmt.Errorf("redis: %s", line)
}

func waitFor(t *testing.T, ch <-chan Event, what string, done func(Event) bool) {
	t.Helper()
	timeout := time.After(15 * time.Second)
	for {
		select {
		case e := <-ch:
			if e.Type == "msg" && done(e) {
				return
			}
		case <-timeout:
			t.Fatalf("timed out waiting for: %s", what)
		}
	}
}

// Admin panel: run commands in a container, read its stats, and edit env and limits with a restart.
func TestDockerAdmin(t *testing.T) {
	if exec.Command("docker", "image", "inspect", testImage).Run() != nil {
		t.Skip("Docker or the workload image is missing")
	}
	t.Cleanup(func() { exec.Command("docker", "rm", "-f", "nodelab-test-admin").Run() })
	l := New([]string{os.Args[0], "work"}, testImage, "http://127.0.0.1:1", "docker")
	must(t, l.AddNode(Node{ID: "test-admin", Role: "web"}))
	must(t, l.AddNode(Node{ID: "proc", Role: "web", Runtime: "process"}))
	if err := l.UpdateNode("proc", Node{CPUs: 1}); err == nil {
		t.Fatal("process node accepted a CPU limit")
	}
	if _, err := l.Exec("test-admin", "true"); err == nil {
		t.Fatal("exec worked on a stopped node")
	}
	must(t, l.Start())
	defer l.Stop()

	// stdout and stderr arrive on separate streams, so their order isn't fixed
	if out, err := l.Exec("test-admin", "echo hi; echo oops >&2"); err != nil || !strings.Contains(out, "hi\n") || !strings.Contains(out, "oops\n") {
		t.Fatalf("exec: %q %v", out, err)
	}
	if out, err := l.Exec("test-admin", "exit 3"); err == nil {
		t.Fatalf("a failing command reported success: %q", out)
	}
	if _, err := l.Exec("proc", "true"); err == nil {
		t.Fatal("exec ran on a process node")
	}
	if s, err := l.Stats("test-admin"); err != nil || !strings.HasSuffix(s.CPU, "%") || !strings.Contains(s.Memory, "/") {
		t.Fatalf("stats: %+v %v", s, err)
	}

	must(t, l.UpdateNode("test-admin", Node{Env: map[string]string{"GREETING": "hello"}, MemoryMB: 64, CPUs: 0.5}))
	if out, _ := l.Exec("test-admin", "echo $GREETING"); out != "hello\n" {
		t.Fatalf("env after update: %q (the node should have restarted with it)", out)
	}
	out, err := exec.Command("docker", "inspect", "-f", "{{.HostConfig.Memory}} {{.HostConfig.NanoCpus}}", "nodelab-test-admin").Output()
	if err != nil || strings.TrimSpace(string(out)) != "67108864 500000000" {
		t.Fatalf("limits: %q %v", out, err)
	}
	if s := l.State(); s.Nodes[1].State != "running" || s.Nodes[1].Port == 0 {
		t.Fatalf("node after update: %+v", s.Nodes[1])
	}
}

// Export -> YAML -> Load gives back the same lab; a bad topology changes nothing.
func TestTopologyRoundTrip(t *testing.T) {
	l := New(nil, "img", "http://127.0.0.1:1", "docker")
	must(t, l.AddNode(Node{ID: "a", Role: "web", X: 10, Y: 20, Env: map[string]string{"K": "v"}, CPUs: 0.5, MemoryMB: 128}))
	must(t, l.AddNode(Node{ID: "b", Image: "raftkv:latest", Volume: "/app/data", Command: []string{"--flag", "x"}}))
	must(t, l.AddNode(Node{ID: "db", Role: "redis"}))
	must(t, l.AddEdge("a", "b"))
	must(t, l.AddEdge("a", "db"))
	must(t, l.SetFaults("a__b", Faults{LatencyMs: 250, DropPct: 5, Partitioned: true}))

	text := l.Export().YAML()
	tp, err := ParseTopology(text)
	must(t, err)
	l2 := New(nil, "img", "http://127.0.0.1:1", "docker")
	must(t, l2.Load(tp))
	got, want := l2.State(), l.State()
	if b1, b2 := mustJSON(t, got), mustJSON(t, want); b1 != b2 {
		t.Fatalf("round trip changed the lab\nYAML:\n%s\ngot  %s\nwant %s", text, b1, b2)
	}
	if strings.Contains(string(text), "state:") || strings.Contains(string(text), "tcp:") {
		t.Fatalf("runtime or derived fields leaked into YAML:\n%s", text)
	}

	before := mustJSON(t, l2.State())
	for _, bad := range []string{
		"nodes:\n  - {id: x, role: web}\nedges:\n  - {from: x, to: missing}\n",
		"nodes:\n  - {id: x, role: web, colour: red}\n",
		"nodes:\n  - {id: x, role: web}\n  - {id: x, role: lb}\n",
		"nodes:\n  - {id: x, role: web, runtime: process, cpus: 1}\n",
	} {
		tp, err := ParseTopology([]byte(bad))
		if err == nil {
			err = l2.Load(tp)
		}
		if err == nil {
			t.Fatalf("accepted a bad topology:\n%s", bad)
		}
	}
	if after := mustJSON(t, l2.State()); after != before {
		t.Fatal("a rejected topology changed the lab")
	}
}

func TestScaleGroup(t *testing.T) {
	l := New(nil, "img", "http://127.0.0.1:1", "docker")
	must(t, l.AddNode(Node{ID: "lb", Role: "lb"}))
	must(t, l.AddNode(Node{ID: "db", Role: "redis"}))
	for _, id := range []string{"web1", "web2", "web3"} {
		must(t, l.AddNode(Node{ID: id, Role: "web", Env: map[string]string{"K": "v"}, Y: 100}))
		must(t, l.AddEdge("lb", id))
	}
	must(t, l.AddEdge("web1", "db"))
	must(t, l.SetFaults("lb__web1", Faults{LatencyMs: 300}))

	must(t, l.ScaleGroup("web", 6))
	g := l.Group("web")
	if len(g) != 6 || g[5].ID != "web6" || g[5].Env["K"] != "v" {
		t.Fatalf("after scaling to 6: %+v", g)
	}
	edges := map[string]Edge{}
	for _, e := range l.State().Edges {
		edges[e.ID] = e
	}
	if e, ok := edges["lb__web6"]; !ok || e.LatencyMs != 0 {
		t.Fatalf("new member's edge from lb: %+v %v (want it, without faults)", e, ok)
	}
	if _, ok := edges["web6__db"]; !ok {
		t.Fatal("new member has no edge to the database")
	}

	must(t, l.ScaleGroup("web", 2))
	if g := l.Group("web"); len(g) != 2 || g[1].ID != "web2" {
		t.Fatalf("after scaling to 2: %+v", g)
	}
	if len(l.State().Edges) != 3 { // lb->web1, lb->web2, web1->db
		t.Fatalf("edges left: %+v", l.State().Edges)
	}
	if l.ScaleGroup("nothing", 3) == nil || l.ScaleGroup("web", 0) == nil {
		t.Fatal("bad scale accepted")
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	must(t, err)
	return string(b)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
