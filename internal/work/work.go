// Package work holds the built-in workloads a node can run: `nodelab work <role>`.
package work

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"errors"
	"math/rand/v2"
	"net"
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
		return web(id, peers)
	case "lb":
		return lb(peers)
	case "client":
		return client(peers)
	case "load":
		return load(peers)
	}
	return fmt.Errorf("unknown role %q (want web, lb, client or load)", role)
}

// web does a little simulated work per request: /work takes 20-50 ms, /slow 200-400 ms.
// Its peers are dependencies, such as databases: while one doesn't answer, requests fail with 503.
func web(id string, peers *peerSet) error {
	var mu sync.Mutex
	var down string // a dependency that failed its last check
	go func() {
		for range time.Tick(time.Second) {
			bad := ""
			for _, addr := range peers.list() {
				if err := probe(addr); err != nil {
					bad = fmt.Sprintf("dependency %s: %v", addr, err)
					break
				}
			}
			mu.Lock()
			if bad != down {
				log.Print(cmp.Or(bad, "dependencies answering again"))
			}
			down = bad
			mu.Unlock()
		}
	}()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		bad := down
		mu.Unlock()
		var ms int
		switch r.URL.Path {
		case "/work":
			ms = 20 + rand.IntN(30)
		case "/slow":
			ms = 200 + rand.IntN(200)
		default:
			http.NotFound(w, r)
			return
		}
		if bad != "" {
			http.Error(w, bad, http.StatusServiceUnavailable)
			return
		}
		time.Sleep(time.Duration(ms) * time.Millisecond)
		fmt.Fprintf(w, "handled by %s\n", id)
	})
	return http.ListenAndServe(os.Getenv("NODELAB_LISTEN"), mux)
}

// probe checks that a dependency answers, without speaking its protocol. It sends a PostgreSQL
// SSLRequest, which PostgreSQL answers with one byte. Redis and HTTP servers wait for a line
// break, so after a short pause it sends one, and they answer with an error line or a 400.
// A node that is down, or cut off by a partition, answers nothing.
func probe(addr string) error {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	if _, err := c.Write([]byte{0, 0, 0, 8, 4, 210, 22, 47}); err != nil {
		return err
	}
	buf := make([]byte, 1)
	c.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if _, err := c.Read(buf); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrDeadlineExceeded) {
		return fmt.Errorf("no answer")
	}
	c.Write([]byte("\r\n"))
	c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c.Read(buf); err != nil {
		return fmt.Errorf("no answer")
	}
	return nil
}

// lb round-robins each request across its peers and fails over to the next peer on an error.
func lb(peers *peerSet) error {
	var next atomic.Uint64
	hc := &http.Client{Timeout: 2 * time.Second}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		addrs := peers.list()
		start := int(next.Add(1))
		for i := range addrs {
			resp, err := hc.Get("http://" + addrs[(start+i)%len(addrs)] + r.URL.Path)
			if err != nil {
				continue
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode >= 500 {
				continue
			}
			w.WriteHeader(resp.StatusCode) // keep a 404 a 404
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
