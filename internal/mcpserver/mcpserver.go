// Package mcpserver exposes a lab to AI clients over MCP. Each tool calls the same Lab method
// as the matching HTTP route, so the two stay in step.
package mcpserver

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Jmarquez03/nodelab/internal/sim"
	"github.com/Jmarquez03/nodelab/templates"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const instructions = `nodelab runs a distributed-systems lab on this machine: real processes or Docker containers ("nodes")
joined by proxied links ("edges", ids like from__to) where you can add latency, drop messages or cut the link.
Start with get_topology. Build with create_node and connect (or load_topology with a template), then
start_simulation. Watch get_metrics, get_messages and get_logs; break things with inject_fault and kill_node;
look inside a container with exec_in_node. Built-in roles: client, load, lb, web, postgres, redis.
A web node treats every node it connects to as a dependency and answers 503 while one is down.`

type none struct{}

type nodeArg struct {
	Node string `json:"node" jsonschema:"node id"`
}

type edgeArg struct {
	From string `json:"from" jsonschema:"id of the node that sends"`
	To   string `json:"to" jsonschema:"id of the node that receives"`
}

func (e edgeArg) id() string { return e.From + "__" + e.To }

func text(s string) (*mcp.CallToolResult, any, error) {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}, nil, nil
}

func asJSON(v any) (*mcp.CallToolResult, any, error) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, nil, err
	}
	return text(string(b))
}

func done(err error, msg string) (*mcp.CallToolResult, any, error) {
	if err != nil {
		return nil, nil, err
	}
	return text(msg)
}

func tool[In any](s *mcp.Server, name, desc string, h func(In) (*mcp.CallToolResult, any, error)) {
	mcp.AddTool(s, &mcp.Tool{Name: name, Description: desc}, func(_ context.Context, _ *mcp.CallToolRequest, in In) (*mcp.CallToolResult, any, error) {
		return h(in)
	})
}

// New builds the MCP server for l.
func New(l *sim.Lab) *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "nodelab", Version: "0.3.0"}, &mcp.ServerOptions{Instructions: instructions})

	tool(s, "get_topology", "The lab's design as YAML (nodes, edges, faults), then whether it runs and each node's state and port.",
		func(none) (*mcp.CallToolResult, any, error) {
			st := l.State()
			var b strings.Builder
			b.Write(l.Export().YAML())
			fmt.Fprintf(&b, "\n# running: %v, new nodes default to %s\n", st.Running, st.DefaultRuntime)
			for _, n := range st.Nodes {
				fmt.Fprintf(&b, "# %s: %s", n.ID, n.State)
				if n.Port > 0 {
					fmt.Fprintf(&b, ", reachable at 127.0.0.1:%d", n.Port)
				}
				b.WriteString("\n")
			}
			return text(b.String())
		})

	names := []string{}
	for _, t := range templates.List() {
		names = append(names, t.Name+" ("+t.Description+")")
	}
	tool(s, "load_topology", "Replace the whole lab with YAML in the get_topology format, or with a template: "+strings.Join(names, "; ")+". Stops the lab. Data volumes are kept.",
		func(in struct {
			YAML     string `json:"yaml,omitempty" jsonschema:"topology YAML"`
			Template string `json:"template,omitempty" jsonschema:"template name; used when yaml is empty"`
		}) (*mcp.CallToolResult, any, error) {
			var t sim.Topology
			var err error
			if in.YAML != "" {
				t, err = sim.ParseTopology([]byte(in.YAML))
			} else {
				t, err = templates.Get(in.Template)
			}
			if err == nil {
				err = l.Load(t)
			}
			return done(err, fmt.Sprintf("loaded %d nodes and %d edges; call start_simulation to run them", len(t.Nodes), len(t.Edges)))
		})

	tool(s, "create_node", "Add a node. Give a built-in role, or your own image (Docker) or command (process). Starts at once if the lab runs.",
		func(in struct {
			ID       string            `json:"id" jsonschema:"letters, digits, - or _"`
			Role     string            `json:"role,omitempty" jsonschema:"client, load, lb, web, postgres or redis"`
			Image    string            `json:"image,omitempty" jsonschema:"your own Docker image"`
			Command  []string          `json:"command,omitempty" jsonschema:"process command, or arguments for the image"`
			Runtime  string            `json:"runtime,omitempty" jsonschema:"docker or process; default is the lab's"`
			Host     string            `json:"host,omitempty" jsonschema:"machine to run on, from list_hosts; default is the server's"`
			Env      map[string]string `json:"env,omitempty"`
			Volume   string            `json:"volume,omitempty" jsonschema:"Docker only: path of a data volume kept across restarts"`
			CPUs     float64           `json:"cpus,omitempty" jsonschema:"Docker only: CPU limit"`
			MemoryMB int               `json:"memoryMb,omitempty" jsonschema:"Docker only: memory limit"`
			X        float64           `json:"x,omitempty" jsonschema:"position on the graph; placed automatically if omitted"`
			Y        float64           `json:"y,omitempty"`
		}) (*mcp.CallToolResult, any, error) {
			if in.X == 0 && in.Y == 0 {
				i := len(l.State().Nodes)
				in.X, in.Y = float64(120+(i%5)*140), float64(120+(i/5)*130)
			}
			n := sim.Node{ID: in.ID, Role: in.Role, Image: in.Image, Command: in.Command, Runtime: in.Runtime, Host: in.Host, Env: in.Env,
				Volume: in.Volume, CPUs: in.CPUs, MemoryMB: in.MemoryMB, X: in.X, Y: in.Y}
			return done(l.AddNode(n), "created "+in.ID)
		})

	tool(s, "update_node", "Change a node's command, image, env, limits or host; fields you leave out keep their values. A running node restarts (on its new host if moved; volume data stays behind).",
		func(in struct {
			Node     string            `json:"node"`
			Image    *string           `json:"image,omitempty"`
			Command  *[]string         `json:"command,omitempty"`
			Env      map[string]string `json:"env,omitempty" jsonschema:"merged into the current env; an empty value removes the key"`
			CPUs     *float64          `json:"cpus,omitempty"`
			MemoryMB *int              `json:"memoryMb,omitempty"`
			Host     *string           `json:"host,omitempty" jsonschema:"move to this machine, from list_hosts; empty for the server's"`
		}) (*mcp.CallToolResult, any, error) {
			n, err := find(l, in.Node)
			if err != nil {
				return nil, nil, err
			}
			if in.Image != nil {
				n.Image = *in.Image
			}
			if in.Command != nil {
				n.Command = *in.Command
			}
			if in.CPUs != nil {
				n.CPUs = *in.CPUs
			}
			if in.MemoryMB != nil {
				n.MemoryMB = *in.MemoryMB
			}
			n.Env = merge(n.Env, in.Env)
			if in.Image != nil || in.Command != nil || in.CPUs != nil || in.MemoryMB != nil || in.Env != nil {
				if err := l.UpdateNode(in.Node, n); err != nil {
					return nil, nil, err
				}
			}
			if in.Host != nil {
				return done(l.SetHost(in.Node, *in.Host), "moved "+in.Node+" to "+cmp.Or(*in.Host, "this machine"))
			}
			return text("updated " + in.Node)
		})

	tool(s, "delete_node", "Remove a node and its edges. Its data volume is kept unless deleteData is true (that can't be undone).",
		func(in struct {
			Node       string `json:"node"`
			DeleteData bool   `json:"deleteData,omitempty"`
		}) (*mcp.CallToolResult, any, error) {
			return done(l.DeleteNode(in.Node, in.DeleteData), "deleted "+in.Node)
		})

	tool(s, "connect", "Add an edge: from sends to to through a proxy where faults apply. The sender sees it in NODELAB_PEERS.",
		func(in edgeArg) (*mcp.CallToolResult, any, error) {
			return done(l.AddEdge(in.From, in.To), "connected "+in.id())
		})
	tool(s, "disconnect", "Remove an edge.", func(in edgeArg) (*mcp.CallToolResult, any, error) {
		return done(l.DeleteEdge(in.id()), "disconnected "+in.id())
	})

	tool(s, "scale_group", "Grow or shrink the nodes named <prefix>1, <prefix>2, ... to count. New members copy the first one's settings and edges.",
		func(in struct {
			Prefix string `json:"prefix" jsonschema:"e.g. web for web1, web2, web3"`
			Count  int    `json:"count"`
		}) (*mcp.CallToolResult, any, error) {
			return done(l.ScaleGroup(in.Prefix, in.Count), fmt.Sprintf("%s now has %d members", in.Prefix, in.Count))
		})

	tool(s, "start_simulation", "Start every node and proxy.", func(none) (*mcp.CallToolResult, any, error) {
		return done(l.Start(), "started")
	})
	tool(s, "stop_simulation", "Stop every node and proxy.", func(none) (*mcp.CallToolResult, any, error) {
		l.Stop()
		return text("stopped")
	})
	tool(s, "kill_node", "Kill a running node, like a crash.", func(in nodeArg) (*mcp.CallToolResult, any, error) {
		return done(l.Kill(in.Node), "killed "+in.Node)
	})
	tool(s, "stop_node", "Stop a node gracefully: SIGTERM (Ctrl+Break for a process), so it can finish requests in flight; killed after 10 s.", func(in nodeArg) (*mcp.CallToolResult, any, error) {
		return done(l.Shutdown(in.Node), "stopping "+in.Node)
	})
	tool(s, "pause_node", "Freeze a node (or resume it): it keeps its port but answers nothing, so callers hang instead of failing fast.",
		func(in struct {
			nodeArg
			Resume bool `json:"resume,omitempty" jsonschema:"true to thaw a paused node"`
		}) (*mcp.CallToolResult, any, error) {
			return done(l.Pause(in.Node, !in.Resume), map[bool]string{false: "paused ", true: "resumed "}[in.Resume]+in.Node)
		})
	tool(s, "restart_node", "Start a node again (or restart a running one).", func(in nodeArg) (*mcp.CallToolResult, any, error) {
		return done(l.Restart(in.Node), "restarted "+in.Node)
	})

	tool(s, "inject_fault", "Set faults on an edge: added latency with optional jitter, a share of messages dropped (connections refused on database edges), a bandwidth cap, or a full partition. Unset values are cleared.",
		func(in struct {
			edgeArg
			LatencyMs     int  `json:"latencyMs,omitempty" jsonschema:"0-60000"`
			JitterMs      int  `json:"jitterMs,omitempty" jsonschema:"each message's latency varies by up to this much, 0-60000"`
			DropPct       int  `json:"dropPct,omitempty" jsonschema:"0-100"`
			Partitioned   bool `json:"partitioned,omitempty"`
			BandwidthKBps int  `json:"bandwidthKBps,omitempty" jsonschema:"cap in KB/s; 0 is unlimited"`
		}) (*mcp.CallToolResult, any, error) {
			return done(l.SetFaults(in.id(), sim.Faults{LatencyMs: in.LatencyMs, JitterMs: in.JitterMs, DropPct: in.DropPct, Partitioned: in.Partitioned, BandwidthKBps: in.BandwidthKBps}), "faults set on "+in.id())
		})
	tool(s, "clear_fault", "Remove all faults from an edge.", func(in edgeArg) (*mcp.CallToolResult, any, error) {
		return done(l.SetFaults(in.id(), sim.Faults{}), "faults cleared on "+in.id())
	})

	tool(s, "start_load", "Configure a load node and (re)start it. It sends requests to the nodes it connects to.",
		func(in struct {
			Node    string `json:"node" jsonschema:"a node with role load"`
			Users   int    `json:"users,omitempty" jsonschema:"virtual users, 1-1000"`
			Pattern string `json:"pattern,omitempty" jsonschema:"constant, ramp, spike or wave"`
			PeriodS int    `json:"periodS,omitempty" jsonschema:"seconds per ramp, spike or wave cycle"`
			ThinkMs int    `json:"thinkMs,omitempty" jsonschema:"pause between a user's requests"`
			Paths   string `json:"paths,omitempty" jsonschema:"request mix, e.g. /work=9,/slow=1"`
		}) (*mcp.CallToolResult, any, error) {
			n, err := find(l, in.Node)
			if err != nil {
				return nil, nil, err
			}
			if n.Role != "load" {
				return nil, nil, fmt.Errorf("%s has role %q; start_load needs a load node", in.Node, n.Role)
			}
			set := map[string]string{"PATTERN": in.Pattern, "PATHS": in.Paths}
			for k, v := range map[string]int{"USERS": in.Users, "PERIOD_S": in.PeriodS, "THINK_MS": in.ThinkMs} {
				if v != 0 {
					set[k] = fmt.Sprint(v)
				}
			}
			for k, v := range set {
				if v != "" {
					n.Env = merge(n.Env, map[string]string{k: v})
				}
			}
			if err := l.UpdateNode(in.Node, n); err != nil {
				return nil, nil, err
			}
			if n.State != "running" { // UpdateNode restarts only a running node
				if err := l.Restart(in.Node); err != nil {
					return nil, nil, err
				}
			}
			return text("load running on " + in.Node + "; it logs users, rps, errors and p50/p99 every 5 s (get_logs)")
		})
	tool(s, "stop_load", "Stop a load node.", func(in nodeArg) (*mcp.CallToolResult, any, error) {
		return done(l.Kill(in.Node), "stopped load on "+in.Node)
	})

	tool(s, "get_logs", "A node's recent stdout and stderr, kept across restarts with started/killed markers.",
		func(in struct {
			Node  string `json:"node"`
			Lines int    `json:"lines,omitempty" jsonschema:"last N lines, default 100"`
		}) (*mcp.CallToolResult, any, error) {
			out, err := l.Logs(in.Node)
			if err != nil {
				return nil, nil, err
			}
			lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
			if in.Lines <= 0 {
				in.Lines = 100
			}
			if len(lines) > in.Lines {
				lines = lines[len(lines)-in.Lines:]
			}
			return text(strings.Join(lines, "\n"))
		})
	tool(s, "get_metrics", "A node's traffic in and out over the last 10 s (rate, error %, p50/p99) and, for Docker nodes, CPU and memory.",
		func(in nodeArg) (*mcp.CallToolResult, any, error) {
			m, err := l.Metrics(in.Node)
			if err != nil {
				return nil, nil, err
			}
			return asJSON(m)
		})
	tool(s, "get_messages", "Recent messages on an edge, newest first (status 0 = dropped by a fault).",
		func(in struct {
			edgeArg
			Limit int `json:"limit,omitempty" jsonschema:"default 20"`
		}) (*mcp.CallToolResult, any, error) {
			if in.Limit <= 0 {
				in.Limit = 20
			}
			msgs, err := l.Messages(in.id(), in.Limit)
			if err != nil {
				return nil, nil, err
			}
			return asJSON(msgs)
		})

	tool(s, "list_hosts", "Machines that can run nodes: this one (local) and joined agents, with CPUs, memory, Docker, and lost=true if an agent stopped sending heartbeats.", func(none) (*mcp.CallToolResult, any, error) {
		return asJSON(l.Hosts())
	})
	tool(s, "exec_in_node", "Run one shell command inside a Docker node and return its output (15 s limit, not interactive).",
		func(in struct {
			Node    string `json:"node"`
			Command string `json:"command" jsonschema:"run with sh -c"`
		}) (*mcp.CallToolResult, any, error) {
			out, err := l.Exec(in.Node, in.Command)
			if err != nil {
				return text(out + "\nerror: " + err.Error())
			}
			return text(out)
		})
	return s
}

func find(l *sim.Lab, id string) (sim.Node, error) {
	for _, n := range l.State().Nodes {
		if n.ID == id {
			return n, nil
		}
	}
	return sim.Node{}, fmt.Errorf("no node %q", id)
}

// merge copies set into a fresh copy of env; an empty value removes the key.
func merge(env, set map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range env {
		out[k] = v
	}
	for k, v := range set {
		if v == "" {
			delete(out, k)
		} else {
			out[k] = v
		}
	}
	return out
}
