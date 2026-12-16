package main

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Jmarquez03/nodelab/internal/setup"
	"github.com/Jmarquez03/nodelab/internal/sim"
)

// The stdio bridge speaks to a real /mcp endpoint: replies come back one per line, notifications
// get none, and a server that isn't running gives a JSON-RPC error instead of a hang.
func TestBridge(t *testing.T) {
	l := sim.New(nil, "img", "http://127.0.0.1:1", "docker")
	l.AddNode(sim.Node{ID: "web1", Role: "web"})
	srv := httptest.NewServer(handler(l, &setup.Setup{Dir: t.TempDir()}))
	defer srv.Close()

	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_topology","arguments":{}}}`,
	}, "\n")
	var out bytes.Buffer
	if err := bridge(srv.URL+"/mcp", strings.NewReader(in), &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("want 3 replies (none for the notification), got %d:\n%s", len(lines), out.String())
	}
	var list struct {
		Result struct{ Tools []struct{ Name string } }
	}
	if err := json.Unmarshal([]byte(lines[1]), &list); err != nil || len(list.Result.Tools) < 20 {
		t.Fatalf("tools/list: %v %s", err, lines[1])
	}
	if !strings.Contains(lines[2], "id: web1") {
		t.Fatalf("get_topology: %s", lines[2])
	}

	out.Reset()
	bridge("http://127.0.0.1:1/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"tools/list"}`), &out)
	if !strings.Contains(out.String(), `"id":7`) || !strings.Contains(out.String(), "isn't running") {
		t.Fatalf("server down: %s", out.String())
	}
}
