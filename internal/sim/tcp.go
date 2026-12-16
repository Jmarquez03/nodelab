package sim

import (
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// tcpProxy forwards raw TCP into a database node. It doesn't parse the protocol, so the
// message log shows connections and bytes, not queries. Faults: latency delays each chunk
// sent to the node, drops refuse new connections, and a partition cuts every open connection.
type tcpProxy struct {
	ln     net.Listener
	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

func newTCPProxy(ln net.Listener) *tcpProxy { return &tcpProxy{ln: ln, conns: map[net.Conn]struct{}{}} }

func (p *tcpProxy) Close() error {
	err := p.ln.Close()
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	p.cutAll()
	return err
}

// cutAll closes every open connection, the way a partition kills idle pooled connections too.
func (p *tcpProxy) cutAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		c.Close()
	}
}

func (p *tcpProxy) track(cs ...net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	for _, c := range cs {
		p.conns[c] = struct{}{}
	}
	return true
}

func (p *tcpProxy) untrack(cs ...net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range cs {
		delete(p.conns, c)
	}
}

func (l *Lab) serveTCP(p *tcpProxy, id, to string) {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return // listener closed
		}
		go l.pipeTCP(p, c, id, to)
	}
}

func (l *Lab) pipeTCP(p *tcpProxy, client net.Conn, id, to string) {
	start := time.Now()
	report := func(path string, status int, bytes int64) {
		l.emit(Event{Type: "msg", Edge: id, Method: "TCP", Path: path, Status: status, Ms: time.Since(start).Milliseconds(), Bytes: bytes})
	}
	f, addr := l.edgeNow(id, to)
	time.Sleep(f.delay())
	if f.Partitioned || rand.IntN(100) < f.DropPct {
		client.Close()
		report("connect", 0, 0)
		return
	}
	var server net.Conn
	err := io.ErrClosedPipe
	if addr != "" {
		server, err = net.DialTimeout("tcp", addr, 2*time.Second)
	}
	if err != nil {
		client.Close()
		report("connect", http.StatusBadGateway, 0) // the node is down
		return
	}
	if !p.track(client, server) {
		client.Close()
		server.Close()
		return
	}
	defer p.untrack(client, server)
	report("connect", http.StatusOK, 0)

	var bytes atomic.Int64
	done := make(chan struct{})
	kbps := func() int { f, _ := l.edgeNow(id, to); return f.BandwidthKBps }
	go func() { // node -> client, as it comes, within the edge's bandwidth
		n, _ := io.Copy(throttled{client, kbps}, server)
		bytes.Add(n)
		client.Close()
		server.Close()
		close(done)
	}()
	buf := make([]byte, 32<<10)
	for { // client -> node, each chunk delayed by the edge's current latency
		n, err := client.Read(buf)
		if n > 0 {
			f, _ := l.edgeNow(id, to)
			time.Sleep(f.delay())
			if _, werr := (throttled{server, kbps}).Write(buf[:n]); werr != nil {
				break
			}
			bytes.Add(int64(n))
		}
		if err != nil {
			break
		}
	}
	client.Close()
	server.Close()
	<-done
	status := http.StatusOK
	if f, _ := l.edgeNow(id, to); f.Partitioned {
		status = 0 // closed by a partition
	}
	report("close", status, bytes.Load())
}
