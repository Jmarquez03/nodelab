package sim

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestJitter(t *testing.T) {
	lo, hi := time.Hour, time.Duration(0)
	for range 2000 {
		d := Faults{LatencyMs: 100, JitterMs: 80}.delay()
		lo, hi = min(lo, d), max(hi, d)
	}
	if lo < 20*time.Millisecond || hi > 180*time.Millisecond || hi-lo < 120*time.Millisecond {
		t.Fatalf("100±80 ms gave %v..%v", lo, hi)
	}
	for range 200 {
		if d := (Faults{LatencyMs: 10, JitterMs: 50}).delay(); d < 0 {
			t.Fatalf("negative delay %v", d)
		}
	}
	if (Faults{JitterMs: -1}).check() == nil || (Faults{BandwidthKBps: -1}).check() == nil {
		t.Fatal("accepted a negative fault")
	}
}

func TestBandwidth(t *testing.T) {
	var out bytes.Buffer
	start := time.Now()
	n, err := throttled{&out, func() int { return 50 }}.Write(make([]byte, 20<<10)) // 20 KB at 50 KB/s
	if took := time.Since(start); err != nil || n != 20<<10 || out.Len() != 20<<10 || took < 350*time.Millisecond || took > 2*time.Second {
		t.Fatalf("wrote %d (%v) in %v, want 20 KB in about 400 ms", n, err, took)
	}
	start = time.Now()
	throttled{&out, func() int { return 0 }}.Write(make([]byte, 1<<20))
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Fatalf("unlimited took %v", took)
	}
}

// Pause makes callers hang; a graceful stop lets a request in flight finish, a kill does not.
func TestPauseAndGracefulStop(t *testing.T) {
	t.Run("process", func(t *testing.T) { testPauseAndStop(t, "process") })
	t.Run("docker", func(t *testing.T) {
		if exec.Command("docker", "image", "inspect", testImage).Run() != nil {
			t.Skip("Docker or the workload image is missing")
		}
		testPauseAndStop(t, "docker")
	})
}

func testPauseAndStop(t *testing.T, runtime string) {
	l := New([]string{os.Args[0], "work"}, testImage, "", runtime)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(l.Peers(r.URL.Query().Get("node")))
	}))
	defer ts.Close()
	l.AgentURL = ts.URL
	must(t, l.AddNode(Node{ID: "a", Role: "client", Env: map[string]string{"RATE": "1"}}))
	must(t, l.AddNode(Node{ID: "w", Role: "web"}))
	must(t, l.AddEdge("a", "w"))
	defer func() {
		if t.Failed() {
			log, _ := l.Logs("w")
			t.Logf("w log:\n%s", log)
		}
	}()
	must(t, l.Start())
	defer l.Stop()

	url := "http://" + strings.Replace(l.Peers("a")["w"], "host.docker.internal", "127.0.0.1", 1) // a container's view of the proxy
	get := func(path string, timeout time.Duration) (int, error) {
		res, err := (&http.Client{Timeout: timeout}).Get(url + path)
		if err != nil {
			return 0, err
		}
		res.Body.Close()
		return res.StatusCode, nil
	}
	up := func() {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
			if code, _ := get("/work", time.Second); code == 200 {
				return
			}
		}
		t.Fatal("w never answered")
	}
	up()

	must(t, l.Pause("w", true))
	if s := nodeState(l, "w"); s != "paused" {
		t.Fatalf("state %q after pause", s)
	}
	if code, err := get("/work", 800*time.Millisecond); err == nil {
		t.Fatalf("a paused node answered %d; callers should hang", code)
	}
	must(t, l.Pause("w", false))
	if code, err := get("/work", 2*time.Second); code != 200 {
		t.Fatalf("after resume: %d %v", code, err)
	}

	inFlight := func(stop func(string) error) (int, error) {
		res := make(chan [2]any, 1)
		go func() { code, err := get("/slow", 5*time.Second); res <- [2]any{code, err} }()
		time.Sleep(80 * time.Millisecond) // /slow takes 200-400 ms
		must(t, stop("w"))
		r := <-res
		err, _ := r[1].(error)
		return r[0].(int), err
	}
	if code, err := inFlight(l.Shutdown); code != 200 {
		t.Fatalf("graceful stop dropped the request in flight: %d %v", code, err)
	}
	waitState(t, l, "w", "stopped")
	if l.Pause("w", true) == nil || l.Shutdown("w") == nil {
		t.Fatal("paused or stopped a node that is not running")
	}

	must(t, l.Restart("w"))
	up()
	if code, err := inFlight(l.Kill); code == 200 {
		t.Fatalf("a kill let the request in flight finish (%v)", err)
	}
	waitState(t, l, "w", "killed")
}

func nodeState(l *Lab, id string) string {
	for _, n := range l.State().Nodes {
		if n.ID == id {
			return n.State
		}
	}
	return ""
}

func waitState(t *testing.T, l *Lab, id, want string) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if nodeState(l, id) == want {
			return
		}
	}
	t.Fatalf("%s is %q, want %q", id, nodeState(l, id), want)
}
