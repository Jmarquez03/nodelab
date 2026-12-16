package agent

import (
	"context"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Jmarquez03/nodelab/internal/sim"
	"github.com/Jmarquez03/nodelab/internal/work"
)

// The test binary doubles as the work binary, for both the server's and the agent's process nodes.
func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == "work" {
		if err := work.Run(os.Args[2]); err != nil {
			log.Fatal(err)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// A second "machine" on loopback runs nodes the server places on it; traffic crosses both ways through the server's proxies.
func TestRemoteNodes(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cert, token, err := Credentials(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	l := sim.New([]string{self, "work"}, "", "", "process")
	l.LAN = "127.0.0.1" // no firewall prompt for the test binary
	l.SetLocalHost(sim.Host{Name: "server"})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go Serve(ctx, ln, l, cert, token)
	agentDone := make(chan struct{})
	go func() {
		Run(ctx, ln.Addr().String(), token, sim.Host{Name: "box2"}, []string{self, "work"})
		close(agentDone)
	}()
	defer func() { stop(); <-agentDone; l.Stop() }()

	for _, n := range []sim.Node{
		{ID: "c1", Role: "client", Env: map[string]string{"RATE": "10"}}, // here, calling box2
		{ID: "w1", Role: "web", Host: "box2"},
		{ID: "c2", Role: "client", Host: "box2", Env: map[string]string{"RATE": "10"}}, // on box2, calling here
		{ID: "w2", Role: "web"},
		{ID: "w3", Role: "web", Host: "nowhere"},
		{ID: "bad", Command: []string{self, "work", "nope"}, Runtime: "process", Host: "box2"}, // crashes at once
	} {
		if err := l.AddNode(n); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range [][2]string{{"c1", "w1"}, {"c2", "w2"}} {
		if err := l.AddEdge(e[0], e[1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Start(); err == nil || !strings.Contains(err.Error(), "isn't connected") {
		t.Fatalf("starting a node on an unknown host: err = %v", err)
	}
	if err := l.DeleteNode("w3", false); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "box2 to join", func() bool { return len(l.Hosts()) == 2 })
	if err := l.Start(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "w1 and c2 running on box2", func() bool { return state(l, "w1") == "running" && state(l, "c2") == "running" })
	for _, e := range l.State().Edges {
		waitFor(t, e.From+" -> "+e.To+" answering 200", func() bool {
			msgs, _ := l.Messages(e.ID, 5)
			return len(msgs) > 0 && msgs[len(msgs)-1].Status == 200
		})
	}
	waitFor(t, "bad's crash and output on the server", func() bool {
		s, _ := l.Logs("bad")
		return state(l, "bad") == "exited" && strings.Contains(s, "nope") && strings.Contains(s, "--- exited")
	})

	if err := l.Kill("w1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "w1 killed", func() bool { return state(l, "w1") == "killed" })
	if err := l.Restart("w1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "w1 back", func() bool { return state(l, "w1") == "running" })
	if s := state(l, "c1"); s != "running" {
		t.Fatalf("c1 = %s; a remote restart shouldn't touch local nodes", s)
	}
	port := 0
	for _, n := range l.State().Nodes {
		if n.ID == "w1" {
			port = n.Port
		}
	}
	l.Stop()
	waitFor(t, "box2 to stop w1", func() bool {
		c, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 200*time.Millisecond)
		if err == nil {
			c.Close()
		}
		return err != nil
	})
}

func state(l *sim.Lab, id string) string {
	for _, n := range l.State().Nodes {
		if n.ID == id {
			return n.State
		}
	}
	return ""
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}
