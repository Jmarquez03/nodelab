// Package work holds the built-in workloads a node can run: `nodelab work <role>`.
package work

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func Run(role string) error {
	id := os.Getenv("NODELAB_NODE_ID")
	log.SetPrefix("[" + id + "] ")
	peers := watchPeers(id)
	switch role {
	case "web":
		return web(id)
	case "lb":
		return lb(peers)
	case "client":
		return client(peers)
	}
	return fmt.Errorf("unknown role %q (want web, lb, or client)", role)
}

// web does a little simulated work per request.
func web(id string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(time.Duration(20+rand.IntN(30)) * time.Millisecond)
		fmt.Fprintf(w, "handled by %s\n", id)
	})
	return http.ListenAndServe(os.Getenv("NODELAB_LISTEN"), mux)
}

// lb round-robins /work across its peers and fails over to the next peer on an error.
func lb(peers *peerSet) error {
	var next atomic.Uint64
	hc := &http.Client{Timeout: 2 * time.Second}
	mux := http.NewServeMux()
	mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
		addrs := peers.list()
		start := int(next.Add(1))
		for i := range addrs {
			resp, err := hc.Get("http://" + addrs[(start+i)%len(addrs)] + "/work")
			if err != nil {
				continue
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode >= 500 {
				continue
			}
			w.Write(body)
			return
		}
		http.Error(w, "no healthy backend", http.StatusServiceUnavailable)
	})
	return http.ListenAndServe(os.Getenv("NODELAB_LISTEN"), mux)
}

// client sends RATE requests per second (default 5) round-robin across its peers.
func client(peers *peerSet) error {
	rate, err := strconv.Atoi(cmp.Or(os.Getenv("RATE"), "5"))
	if err != nil || rate < 1 || rate > 1000 {
		return fmt.Errorf("RATE must be 1-1000")
	}
	hc := &http.Client{Timeout: 5 * time.Second}
	var i int
	for range time.Tick(time.Second / time.Duration(rate)) {
		addrs := peers.list()
		if len(addrs) == 0 {
			continue
		}
		i++
		go func(addr string) {
			resp, err := hc.Get("http://" + addr + "/work")
			if err != nil {
				log.Print(err)
				return
			}
			resp.Body.Close()
		}(addrs[i%len(addrs)])
	}
	return nil
}

type peerSet struct {
	mu    sync.Mutex
	addrs []string
}

func (p *peerSet) list() []string { p.mu.Lock(); defer p.mu.Unlock(); return p.addrs }

func (p *peerSet) set(m map[string]string) {
	var addrs []string
	for _, a := range m {
		addrs = append(addrs, a)
	}
	slices.Sort(addrs)
	p.mu.Lock()
	p.addrs = addrs
	p.mu.Unlock()
}

// watchPeers starts from NODELAB_PEERS and polls the agent so peers added while running show up.
func watchPeers(id string) *peerSet {
	p := &peerSet{}
	m := map[string]string{}
	for _, kv := range strings.Split(os.Getenv("NODELAB_PEERS"), ",") {
		if k, v, ok := strings.Cut(kv, "="); ok {
			m[k] = v
		}
	}
	p.set(m)
	agent := os.Getenv("NODELAB_AGENT")
	if agent == "" {
		return p
	}
	go func() {
		hc := &http.Client{Timeout: 2 * time.Second}
		for range time.Tick(2 * time.Second) {
			resp, err := hc.Get(agent + "/api/peers?node=" + id)
			if err != nil {
				continue
			}
			var m map[string]string
			if json.NewDecoder(resp.Body).Decode(&m) == nil {
				p.set(m)
			}
			resp.Body.Close()
		}
	}()
	return p
}
