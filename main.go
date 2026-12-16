package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"time"

	"github.com/Jmarquez03/nodelab/internal/sim"
	"github.com/Jmarquez03/nodelab/internal/work"
	"github.com/Jmarquez03/nodelab/templates"
)

const (
	addr  = "127.0.0.1:7070"
	image = "ghcr.io/jmarquez03/nodelab:latest"
)

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "server" {
		serve()
		return
	}
	if len(os.Args) >= 3 && os.Args[1] == "work" {
		if err := work.Run(os.Args[2]); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) >= 2 && os.Args[1] == "mcp" {
		url := "http://" + addr + "/mcp"
		if len(os.Args) >= 3 {
			url = os.Args[2]
		}
		if err := bridge(url, os.Stdin, os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	fmt.Fprintln(os.Stderr, "usage: nodelab server [file.nodelab.yaml] | nodelab mcp [url] | nodelab work <role>")
	os.Exit(2)
}

func serve() {
	self, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	runtime := "process"
	if exec.Command("docker", "image", "inspect", image).Run() == nil {
		runtime = "docker"
	} else {
		log.Printf("Docker or the %s image not found; nodes default to processes (build it with: docker build -t %s .)", image, image)
	}
	l := sim.New([]string{self, "work"}, image, "http://"+addr, runtime)
	seed(l)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	srv := &http.Server{Addr: addr, Handler: handler(l)}
	go func() { <-ctx.Done(); l.Stop(); srv.Close() }() // stop nodes so no processes or containers outlive the server
	log.Printf("nodelab running at http://%s", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// seed loads the topology file named after "server", or the web-tier template, so a fresh lab has something to start.
func seed(l *sim.Lab) {
	t, err := templates.Get("web-tier")
	if len(os.Args) >= 3 {
		var b []byte
		if b, err = os.ReadFile(os.Args[2]); err == nil {
			t, err = sim.ParseTopology(b)
		}
	}
	if err == nil {
		err = l.Load(t)
	}
	if err != nil {
		log.Fatal(err)
	}
}

// bridge connects an MCP client that speaks stdio (one JSON-RPC message per line) to the running
// server's /mcp endpoint. The server is stateless and replies with JSON, so each line is one POST
// and each non-empty reply is one line back.
func bridge(url string, stdin io.Reader, stdout io.Writer) error {
	in := bufio.NewScanner(stdin)
	in.Buffer(make([]byte, 64<<10), 16<<20)
	out := bufio.NewWriter(stdout)
	hc := &http.Client{Timeout: 2 * time.Minute}
	var version string // negotiated at initialize; sent on later requests as the HTTP transport requires
	for in.Scan() {
		line := bytes.TrimSpace(in.Bytes())
		if len(line) == 0 {
			continue
		}
		var msg struct {
			ID json.RawMessage `json:"id"`
		}
		json.Unmarshal(line, &msg)
		req, _ := http.NewRequest("POST", url, bytes.NewReader(line))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		if version != "" {
			req.Header.Set("MCP-Protocol-Version", version)
		}
		body, err := post(hc, req)
		if err != nil {
			if msg.ID == nil {
				continue // a notification gets no reply, even an error
			}
			e, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32000, "message": err.Error()}})
			body = e
		}
		if len(body) == 0 {
			continue
		}
		var res struct {
			Result struct {
				ProtocolVersion string `json:"protocolVersion"`
			} `json:"result"`
		}
		if json.Unmarshal(body, &res) == nil && res.Result.ProtocolVersion != "" {
			version = res.Result.ProtocolVersion
		}
		var flat bytes.Buffer
		if json.Compact(&flat, body) != nil {
			flat.Reset()
			flat.Write(body)
		}
		flat.WriteByte('\n')
		out.Write(flat.Bytes())
		out.Flush()
	}
	return in.Err()
}

func post(hc *http.Client, req *http.Request) ([]byte, error) {
	resp, err := hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("nodelab isn't running at %s; start it with: nodelab server", req.URL)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("nodelab answered %s: %s", resp.Status, bytes.TrimSpace(body))
	}
	return bytes.TrimSpace(body), nil
}
