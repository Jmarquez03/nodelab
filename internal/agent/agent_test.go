package agent

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Jmarquez03/nodelab/internal/sim"
)

func TestCredentialsPersist(t *testing.T) {
	dir := t.TempDir()
	_, a, err := Credentials(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, b, err := Credentials(dir)
	if err != nil {
		t.Fatal(err)
	}
	secret, pin, _ := strings.Cut(a, ".")
	if a != b || len(secret) != 32 || len(pin) != 64 {
		t.Fatalf("tokens %q and %q: want the same <32 hex>.<64 hex> both times", a, b)
	}
}

func TestJoinAndLose(t *testing.T) {
	cert, token, err := Credentials(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	l := sim.New(nil, "", "", "process")
	l.SetLocalHost(sim.Host{Name: "server"})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go Serve(ctx, ln, l, cert, token)
	addr := ln.Addr().String()

	secret, pin, _ := strings.Cut(token, ".")
	for name, bad := range map[string]string{
		"wrong-secret": strings.Repeat("0", 32) + "." + pin,
		"wrong-cert":   secret + "." + strings.Repeat("0", 64),
	} {
		bctx, bstop := context.WithTimeout(ctx, 1500*time.Millisecond)
		Run(bctx, addr, bad, sim.Host{Name: name}, nil)
		bstop()
	}
	Run(ctx, addr, "nodot", sim.Host{Name: "nodot"}, nil) // rejected before dialing
	actx, astop := context.WithCancel(ctx)
	go Run(actx, addr, token, sim.Host{Name: "server", CPUs: 99}, nil) // can't replace the local host

	agentCtx, unplug := context.WithCancel(ctx)
	go Run(agentCtx, addr, token, sim.Host{Name: "box2", CPUs: 8, MemMB: 16384, Docker: true}, nil)
	h := waitHost(t, l, "box2", func(h sim.Host) bool { return !h.Lost })
	if h.Addr != "127.0.0.1" || h.CPUs != 8 || h.MemMB != 16384 || !h.Docker {
		t.Fatalf("joined host = %+v", h)
	}
	for _, h := range l.Hosts() {
		if h.Name == "wrong-secret" || h.Name == "wrong-cert" || h.Name == "nodot" || (h.Name == "server" && (h.CPUs == 99 || !h.Local)) {
			t.Fatalf("host %+v should have been refused", h)
		}
	}
	astop()

	unplug()
	start := time.Now()
	waitHost(t, l, "box2", func(h sim.Host) bool { return h.Lost })
	if d := time.Since(start); d < Timeout-Interval || d > Timeout+2*Interval {
		t.Fatalf("lost after %v, want about %v", d, Timeout)
	}
	go Run(ctx, addr, token, sim.Host{Name: "box2"}, nil)
	waitHost(t, l, "box2", func(h sim.Host) bool { return !h.Lost }) // plugged back in
}

func waitHost(t *testing.T, l *sim.Lab, name string, ok func(sim.Host) bool) sim.Host {
	t.Helper()
	deadline := time.Now().Add(Timeout + 3*time.Second)
	for time.Now().Before(deadline) {
		for _, h := range l.Hosts() {
			if h.Name == name && ok(h) {
				return h
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("host %s never reached the wanted state; hosts: %+v", name, l.Hosts())
	return sim.Host{}
}
