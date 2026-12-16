package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"time"

	"github.com/Jmarquez03/nodelab/internal/agent"
	"github.com/Jmarquez03/nodelab/internal/setup"
	"github.com/Jmarquez03/nodelab/internal/sim"
	"github.com/Jmarquez03/nodelab/internal/work"
	"github.com/Jmarquez03/nodelab/templates"
)

// version is set at release: go build -ldflags "-X main.version=v0.1.0"
var version = "dev"

const (
	addr      = "127.0.0.1:7070"
	agentAddr = ":7071" // LAN: agents on other machines dial in (token + TLS)
	image     = "ghcr.io/jmarquez03/nodelab:latest"
)

func main() {
	if len(os.Args) == 1 { // double-clicked
		serve(true)
		return
	}
	if len(os.Args) >= 2 && os.Args[1] == "server" {
		serve(false)
		return
	}
	if len(os.Args) == 2 && (os.Args[1] == "version" || os.Args[1] == "--version") {
		fmt.Println("nodelab", version)
		return
	}
	if len(os.Args) >= 2 && os.Args[1] == "agent" {
		if err := joinAgent(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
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
	fmt.Fprintln(os.Stderr, "usage: nodelab (no arguments: start and open the UI) | nodelab version | nodelab server [file.nodelab.yaml] | nodelab agent --join <host:7071> --token <t> | nodelab mcp [url] | nodelab work <role>")
	os.Exit(2)
}

// serve runs the control plane. open is double-click mode: show the UI in the browser, and if nodelab is
// already running, just show that one.
func serve(open bool) {
	self, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	dir, err := os.UserConfigDir()
	if err != nil {
		log.Fatal(err)
	}
	st := &setup.Setup{Dir: filepath.Join(dir, "nodelab"), Image: image, Exe: self}
	docker := hasImage()
	rt := st.Load().Runtime // the wizard's choice wins over detection
	if rt == "" {
		rt = "process"
		if docker {
			rt = "docker"
		} else {
			log.Printf("Docker or the %s image not found; nodes default to processes. The setup wizard in the UI can fix this.", image)
		}
	}
	l := sim.New([]string{self, "work"}, image, "http://"+addr, rt)
	l.SetLocalHost(thisHost("", docker))
	seed(l)

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		if resp, herr := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + addr + "/api/state"); open && herr == nil && resp.StatusCode == http.StatusOK {
			openBrowser()
			return
		}
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	serveAgents(ctx, l)
	srv := &http.Server{Handler: handler(l, st)}
	go func() { <-ctx.Done(); l.Stop(); srv.Close() }() // stop nodes so no processes or containers outlive the server
	log.Printf("nodelab %s running at http://%s", version, addr)
	if open {
		log.Print("close this window to stop nodelab and every node it started")
		openBrowser()
	}
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func openBrowser() {
	exec.Command("rundll32", "url.dll,FileProtocolHandler", "http://"+addr+"/").Start()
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
	var proto string // negotiated at initialize; sent on later requests as the HTTP transport requires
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
		if proto != "" {
			req.Header.Set("MCP-Protocol-Version", proto)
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
			proto = res.Result.ProtocolVersion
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

// joinAgent runs "nodelab agent --join <addr> --token <t>" until Ctrl-C.
func joinAgent(args []string) error {
	fs := flag.NewFlagSet("agent", flag.ExitOnError)
	join := fs.String("join", "", "server's agent address, host:7071 (printed by nodelab server)")
	token := fs.String("token", "", "join token (printed by nodelab server)")
	name := fs.String("name", "", "host name shown in the lab (default: this machine's name)")
	fs.Parse(args)
	if *join == "" || *token == "" {
		return errors.New("usage: nodelab agent --join <host:7071> --token <token>")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	self, err := os.Executable()
	if err != nil {
		return err
	}
	return agent.Run(ctx, *join, *token, thisHost(*name, hasImage()), []string{self, "work"})
}

// serveAgents opens the LAN agent port and prints how other machines join.
func serveAgents(ctx context.Context, l *sim.Lab) {
	dir, err := os.UserConfigDir()
	if err != nil {
		log.Printf("agents disabled: %v", err)
		return
	}
	cert, token, err := agent.Credentials(filepath.Join(dir, "nodelab"))
	if err != nil {
		log.Printf("agents disabled: %v", err)
		return
	}
	ln, err := net.Listen("tcp", agentAddr)
	if err != nil {
		log.Printf("agents disabled: %v", err)
		return
	}
	_, port, _ := net.SplitHostPort(agentAddr)
	l.Join = fmt.Sprintf("nodelab agent --join %s --token %s", net.JoinHostPort(lanIP(), port), token)
	log.Printf("other machines join with: %s", l.Join)
	go func() {
		if err := agent.Serve(ctx, ln, l, cert, token); err != nil {
			log.Printf("agent port: %v", err)
		}
	}()
}

func hasImage() bool { return exec.Command("docker", "image", "inspect", image).Run() == nil }

func thisHost(name string, docker bool) sim.Host {
	if name == "" {
		name, _ = os.Hostname()
	}
	return sim.Host{Name: name, CPUs: runtime.NumCPU(), MemMB: agent.MemMB(), Docker: docker}
}

// lanIP is the address other machines reach this one at. Dialing UDP sends nothing; it only picks a route.
func lanIP() string {
	c, err := net.Dial("udp", "192.0.2.1:9")
	if err != nil {
		name, _ := os.Hostname()
		return name
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).IP.String()
}
