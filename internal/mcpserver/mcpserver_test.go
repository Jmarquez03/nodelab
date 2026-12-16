package mcpserver

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Jmarquez03/nodelab/internal/sim"
	"github.com/Jmarquez03/nodelab/internal/work"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == "work" {
		if err := work.Run(os.Args[2]); err != nil {
			log.Fatal(err)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// What an AI client does: build a cluster from tools, run load through it, break a link, and find the break
// from metrics and messages. Uses process nodes, so it needs no Docker.
func TestBuildAndDiagnose(t *testing.T) {
	l := sim.New([]string{os.Args[0], "work"}, "img", "http://127.0.0.1:1", "process")
	defer l.Stop()
	ct, st := mcp.NewInMemoryTransports()
	ctx := context.Background()
	if _, err := New(l).Connect(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()

	call := func(name string, args map[string]any) (string, bool) {
		t.Helper()
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var b strings.Builder
		for _, c := range res.Content {
			b.WriteString(c.(*mcp.TextContent).Text)
		}
		return b.String(), res.IsError
	}
	ok := func(name string, args map[string]any) string {
		t.Helper()
		out, isErr := call(name, args)
		if isErr {
			t.Fatalf("%s %v: %s", name, args, out)
		}
		return out
	}
	metrics := func(node string) sim.Metrics {
		var m sim.Metrics
		json.Unmarshal([]byte(ok("get_metrics", map[string]any{"node": node})), &m)
		return m
	}
	eventually := func(what string, cond func() bool) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); !cond(); time.Sleep(200 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for " + what)
			}
		}
	}

	tools, err := cs.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	have := map[string]bool{}
	for _, tl := range tools.Tools {
		have[tl.Name] = true
	}
	for _, want := range []string{"get_topology", "load_topology", "create_node", "update_node", "delete_node", "connect", "disconnect",
		"scale_group", "start_simulation", "stop_simulation", "kill_node", "stop_node", "pause_node", "restart_node", "inject_fault", "clear_fault",
		"start_load", "stop_load", "get_logs", "get_metrics", "get_messages", "list_hosts", "exec_in_node"} {
		if !have[want] {
			t.Errorf("missing tool %s", want)
		}
	}

	ok("create_node", map[string]any{"id": "load1", "role": "load"})
	ok("create_node", map[string]any{"id": "lb", "role": "lb"})
	ok("create_node", map[string]any{"id": "web1", "role": "web"})
	if out, isErr := call("create_node", map[string]any{"id": "web1", "role": "web"}); !isErr || !strings.Contains(out, "already exists") {
		t.Fatalf("duplicate node: isError=%v %q", isErr, out)
	}
	ok("connect", map[string]any{"from": "load1", "to": "lb"})
	ok("connect", map[string]any{"from": "lb", "to": "web1"})
	ok("scale_group", map[string]any{"prefix": "web", "count": 2})
	if topo := ok("get_topology", nil); !strings.Contains(topo, "id: web2") || !strings.Contains(topo, "to: web2") {
		t.Fatalf("scale_group didn't add web2 with its edge:\n%s", topo)
	}
	ok("start_simulation", nil)
	ok("start_load", map[string]any{"node": "load1", "users": 4, "thinkMs": 100})
	eventually("traffic into lb", func() bool { return metrics("lb").In.Messages > 5 })

	// Break web1's link; lb fails over to web2, so the client sees no errors, but the link shows them.
	ok("inject_fault", map[string]any{"from": "lb", "to": "web1", "partitioned": true})
	eventually("errors on the cut link", func() bool { return metrics("web1").In.ErrorPct == 100 })
	if msgs := ok("get_messages", map[string]any{"from": "lb", "to": "web1", "limit": 3}); !strings.Contains(msgs, `"status": 0`) {
		t.Fatalf("messages on a partitioned edge should show drops: %s", msgs)
	}
	time.Sleep(1500 * time.Millisecond) // let the load generator's window see only post-fault traffic
	if m := metrics("load1"); m.Out.ErrorPct != 0 || m.Out.Messages == 0 {
		t.Fatalf("lb should hide the cut link from load1: %+v", m.Out)
	}
	ok("clear_fault", map[string]any{"from": "lb", "to": "web1"})

	if logs := ok("get_logs", map[string]any{"node": "load1", "lines": 5}); !strings.Contains(logs, "load: constant, 4 users") {
		t.Fatalf("load1 logs: %s", logs)
	}
	if out, _ := call("exec_in_node", map[string]any{"node": "web1", "command": "true"}); !strings.Contains(out, "not a container") {
		t.Fatalf("exec on a process node: %s", out)
	}
	ok("stop_load", map[string]any{"node": "load1"})
	ok("stop_simulation", nil)
	if out := ok("load_topology", map[string]any{"template": "web-tier"}); !strings.Contains(out, "5 nodes") {
		t.Fatalf("load_topology: %s", out)
	}
}
