package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"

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
	fmt.Fprintln(os.Stderr, "usage: nodelab server [file.nodelab.yaml] | nodelab work <role>")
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
