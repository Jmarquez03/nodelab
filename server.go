package main

import (
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"

	"github.com/Jmarquez03/nodelab/internal/mcpserver"
	"github.com/Jmarquez03/nodelab/internal/setup"
	"github.com/Jmarquez03/nodelab/internal/sim"
	"github.com/Jmarquez03/nodelab/templates"
	"github.com/Jmarquez03/nodelab/web"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func handler(l *sim.Lab, st *setup.Setup) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, l.State()) })
	mux.HandleFunc("GET /api/setup", func(w http.ResponseWriter, r *http.Request) {
		s := st.Check()
		s.Runtime = l.State().DefaultRuntime
		writeJSON(w, s)
	})
	mux.HandleFunc("GET /api/setup/settings", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, st.Load()) }) // fast: no Docker probe
	mux.HandleFunc("POST /api/setup/jobs/{name}", func(w http.ResponseWriter, r *http.Request) { reply(w, st.Start(r.PathValue("name"))) })
	mux.HandleFunc("POST /api/setup/finish", func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			Runtime  string `json:"runtime"`
			Template string `json:"template"`
		}
		if !readJSON(w, r, &b) {
			return
		}
		err := l.SetDefaultRuntime(b.Runtime)
		if err == nil && b.Template != "" {
			var t sim.Topology
			if t, err = templates.Get(b.Template); err == nil {
				err = l.Load(t)
			}
		}
		if err == nil {
			err = st.Save(setup.Settings{Runtime: b.Runtime, Done: true})
		}
		reply(w, err)
	})
	mux.HandleFunc("GET /api/hosts", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, l.Hosts()) })
	mux.HandleFunc("GET /api/join", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, map[string]string{"command": l.Join}) })
	mux.HandleFunc("GET /api/peers", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, l.Peers(r.URL.Query().Get("node"))) })
	mux.HandleFunc("GET /api/topology", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/yaml")
		w.Header().Set("Content-Disposition", `attachment; filename="lab.nodelab.yaml"`)
		w.Write(l.Export().YAML())
	})
	// replaces the whole lab with the YAML in the body; the lab stops first
	mux.HandleFunc("PUT /api/topology", func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		t, err := sim.ParseTopology(b)
		if err == nil {
			err = l.Load(t)
		}
		reply(w, err)
	})
	mux.HandleFunc("GET /api/templates", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, templates.List()) })
	mux.HandleFunc("POST /api/templates/{name}", func(w http.ResponseWriter, r *http.Request) {
		t, err := templates.Get(r.PathValue("name"))
		if err == nil {
			err = l.Load(t)
		}
		reply(w, err)
	})
	mux.HandleFunc("POST /api/start", func(w http.ResponseWriter, r *http.Request) { reply(w, l.Start()) })
	mux.HandleFunc("POST /api/stop", func(w http.ResponseWriter, r *http.Request) { l.Stop(); reply(w, nil) })
	mux.HandleFunc("POST /api/nodes", func(w http.ResponseWriter, r *http.Request) {
		var n sim.Node
		if readJSON(w, r, &n) {
			reply(w, l.AddNode(n))
		}
	})
	mux.HandleFunc("POST /api/nodes/{id}/move", func(w http.ResponseWriter, r *http.Request) {
		var p struct{ X, Y float64 }
		if readJSON(w, r, &p) {
			reply(w, l.MoveNode(r.PathValue("id"), p.X, p.Y))
		}
	})
	// replaces command, image, env, cpus and memoryMb; a running node restarts with them
	mux.HandleFunc("PUT /api/nodes/{id}", func(w http.ResponseWriter, r *http.Request) {
		var n sim.Node
		if readJSON(w, r, &n) {
			reply(w, l.UpdateNode(r.PathValue("id"), n))
		}
	})
	mux.HandleFunc("GET /api/nodes/{id}/stats", func(w http.ResponseWriter, r *http.Request) {
		s, err := l.Stats(r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, s)
	})
	mux.HandleFunc("POST /api/nodes/{id}/exec", func(w http.ResponseWriter, r *http.Request) {
		var p struct{ Command string }
		if !readJSON(w, r, &p) {
			return
		}
		out, err := l.Exec(r.PathValue("id"), p.Command)
		res := struct {
			Output string `json:"output"`
			Error  string `json:"error,omitempty"`
		}{Output: out}
		if err != nil {
			res.Error = err.Error()
		}
		writeJSON(w, res)
	})
	mux.HandleFunc("POST /api/nodes/{id}/host", func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			Host string `json:"host"`
		}
		if readJSON(w, r, &b) {
			reply(w, l.SetHost(r.PathValue("id"), b.Host))
		}
	})
	mux.HandleFunc("POST /api/nodes/{id}/kill", func(w http.ResponseWriter, r *http.Request) { reply(w, l.Kill(r.PathValue("id"))) })
	mux.HandleFunc("POST /api/nodes/{id}/restart", func(w http.ResponseWriter, r *http.Request) { reply(w, l.Restart(r.PathValue("id"))) })
	mux.HandleFunc("POST /api/nodes/{id}/stop", func(w http.ResponseWriter, r *http.Request) { reply(w, l.Shutdown(r.PathValue("id"))) })
	mux.HandleFunc("POST /api/nodes/{id}/pause", func(w http.ResponseWriter, r *http.Request) { reply(w, l.Pause(r.PathValue("id"), true)) })
	mux.HandleFunc("POST /api/nodes/{id}/resume", func(w http.ResponseWriter, r *http.Request) { reply(w, l.Pause(r.PathValue("id"), false)) })
	mux.HandleFunc("GET /api/nodes/{id}/logs", func(w http.ResponseWriter, r *http.Request) {
		text, err := l.Logs(r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprint(w, text)
	})
	// ?volume=delete also removes the node's data volume; by default it is kept
	mux.HandleFunc("DELETE /api/nodes/{id}", func(w http.ResponseWriter, r *http.Request) {
		reply(w, l.DeleteNode(r.PathValue("id"), r.URL.Query().Get("volume") == "delete"))
	})
	// grows or shrinks the nodes named <prefix>1, <prefix>2, ... to count members
	mux.HandleFunc("POST /api/groups/{prefix}/scale", func(w http.ResponseWriter, r *http.Request) {
		var p struct{ Count int }
		if readJSON(w, r, &p) {
			reply(w, l.ScaleGroup(r.PathValue("prefix"), p.Count))
		}
	})
	mux.HandleFunc("POST /api/edges", func(w http.ResponseWriter, r *http.Request) {
		var p struct{ From, To string }
		if readJSON(w, r, &p) {
			reply(w, l.AddEdge(p.From, p.To))
		}
	})
	mux.HandleFunc("PUT /api/edges/{id}/faults", func(w http.ResponseWriter, r *http.Request) {
		var f sim.Faults
		if readJSON(w, r, &f) {
			reply(w, l.SetFaults(r.PathValue("id"), f))
		}
	})
	mux.HandleFunc("DELETE /api/edges/{id}", func(w http.ResponseWriter, r *http.Request) { reply(w, l.DeleteEdge(r.PathValue("id"))) })
	mux.HandleFunc("GET /api/events", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		ch, cancel := l.Subscribe()
		defer cancel()
		rc := http.NewResponseController(w)
		send := func(e sim.Event) error {
			b, _ := json.Marshal(e)
			if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
				return err
			}
			return rc.Flush()
		}
		if send(sim.Event{Type: "state", State: l.State()}) != nil {
			return
		}
		for {
			select {
			case <-r.Context().Done():
				return
			case e := <-ch:
				if send(e) != nil {
					return
				}
			}
		}
	})
	// MCP over Streamable HTTP. Stateless JSON replies keep the stdio bridge (nodelab mcp) a plain pipe.
	srv := mcpserver.New(l)
	mux.Handle("/mcp", mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
	dist, _ := fs.Sub(web.Dist, "dist")
	mux.Handle("/", http.FileServerFS(dist))
	return localOnly(mux)
}

// localOnly blocks DNS rebinding (foreign Host) and cross-site requests (foreign Origin):
// this API can start arbitrary processes, so only this machine's pages may call it.
func localOnly(next http.Handler) http.Handler {
	loopback := func(hostport string) bool {
		h, _, err := net.SplitHostPort(hostport)
		if err != nil {
			h = hostport
		}
		return h == "localhost" || h == "127.0.0.1" || h == "::1"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil && h == "host.docker.internal" && r.URL.Path == "/api/peers" {
			host = "localhost" // containers poll their peers through Docker's host alias
		}
		if !loopback(host) {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		if o := r.Header.Get("Origin"); o != "" {
			if u, err := url.Parse(o); err != nil || !loopback(u.Host) {
				http.Error(w, "forbidden origin", http.StatusForbidden)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(v); err != nil {
		http.Error(w, "bad json: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func reply(w http.ResponseWriter, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
