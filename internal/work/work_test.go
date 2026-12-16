package work

import (
	"bufio"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLoadPatterns(t *testing.T) {
	c := loadConfig{users: 20, periodS: 60}
	for _, tc := range []struct {
		pattern string
		at      float64
		want    int
	}{
		{"constant", 0, 20}, {"constant", 500, 20},
		{"ramp", 0, 0}, {"ramp", 30, 10}, {"ramp", 60, 20}, {"ramp", 600, 20},
		{"spike", 0, 4}, {"spike", 49, 4}, {"spike", 50, 20}, {"spike", 59, 20}, {"spike", 61, 4},
		{"wave", 0, 0}, {"wave", 30, 20}, {"wave", 60, 0},
	} {
		c.pattern = tc.pattern
		if got := c.active(tc.at); got != tc.want {
			t.Errorf("%s at %vs: %d users, want %d", tc.pattern, tc.at, got, tc.want)
		}
	}
}

func TestLoadConfig(t *testing.T) {
	t.Setenv("USERS", "5")
	t.Setenv("PATHS", "/work=3, /slow")
	c, err := readLoadConfig()
	if err != nil || c.users != 5 || len(c.paths) != 4 || c.paths[3] != "/slow" || c.pattern != "constant" {
		t.Fatalf("%+v %v", c, err)
	}
	for key, bad := range map[string]string{"USERS": "0", "PATTERN": "zigzag", "PATHS": "work", "THINK_MS": "x"} {
		t.Setenv(key, bad)
		if _, err := readLoadConfig(); err == nil {
			t.Errorf("%s=%s accepted", key, bad)
		}
		t.Setenv(key, "")
	}
}

// The probe must pass for a server that answers right away (PostgreSQL) and one that waits for a
// line break (Redis, HTTP), and fail for one that accepts and closes (the proxy, when the node is down).
func TestProbe(t *testing.T) {
	serve := func(handle func(net.Conn)) string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func() { defer c.Close(); handle(c) }()
			}
		}()
		return ln.Addr().String()
	}
	postgres := serve(func(c net.Conn) { c.Read(make([]byte, 8)); c.Write([]byte("N")) })
	// Like real Redis: silent after binary bytes, +PONG for a clean PING.
	redis := serve(func(c net.Conn) {
		if line, err := bufio.NewReader(c).ReadString('\n'); err == nil && line == "PING\r\n" {
			c.Write([]byte("+PONG\r\n"))
		} else {
			time.Sleep(2 * time.Second)
		}
	})
	web := httptest.NewServer(http.NotFoundHandler())
	defer web.Close()
	down := serve(func(c net.Conn) {})
	if err := probe(postgres); err != nil {
		t.Errorf("postgres-like: %v", err)
	}
	if err := probe(redis); err != nil {
		t.Errorf("redis-like: %v", err)
	}
	if err := probe(strings.TrimPrefix(web.URL, "http://")); err != nil {
		t.Errorf("HTTP server: %v", err)
	}
	if err := probe(down); err == nil {
		t.Error("a server that closes at once passed")
	}
}
