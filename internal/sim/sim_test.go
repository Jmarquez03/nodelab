package sim

import (
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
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

// Real processes: client -> lb -> web1, web2. Killing web1 must not fail any client
// request (the lb fails over), and partitioning client -> lb must drop everything.
func TestKillAndPartition(t *testing.T) {
	l := New([]string{os.Args[0], "work"}, "", "", "process")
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

	must(t, l.SetFaults("client__lb", 0, 0, true))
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

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
