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
	fmt.Fprintln(os.Stderr, "usage: nodelab server | nodelab work <role>")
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
	seedDemo(l)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	srv := &http.Server{Addr: addr, Handler: handler(l)}
	go func() { <-ctx.Done(); l.Stop(); srv.Close() }() // stop nodes so no processes or containers outlive the server
	log.Printf("nodelab running at http://%s", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// seedDemo loads client -> lb -> web1..3 so a fresh lab has something to start.
func seedDemo(l *sim.Lab) {
	nodes := []sim.Node{
		{ID: "client", Role: "client", X: 120, Y: 260},
		{ID: "lb", Role: "lb", X: 360, Y: 260},
		{ID: "web1", Role: "web", X: 620, Y: 120},
		{ID: "web2", Role: "web", X: 620, Y: 260},
		{ID: "web3", Role: "web", X: 620, Y: 400},
	}
	for _, n := range nodes {
		must(l.AddNode(n))
	}
	for _, e := range [][2]string{{"client", "lb"}, {"lb", "web1"}, {"lb", "web2"}, {"lb", "web3"}} {
		must(l.AddEdge(e[0], e[1]))
	}
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
