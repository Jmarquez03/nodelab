package work

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"math"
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

// loadConfig is read from env, so the UI's node settings (and YAML) configure it.
type loadConfig struct {
	users, thinkMs, periodS int
	pattern                 string
	paths                   []string // one entry per unit of weight, so a random pick honours the mix
}

func readLoadConfig() (loadConfig, error) {
	var errs []error
	num := func(key string, def, lo, hi int) int {
		v, err := strconv.Atoi(cmp.Or(os.Getenv(key), strconv.Itoa(def)))
		if err != nil || v < lo || v > hi {
			errs = append(errs, fmt.Errorf("%s must be %d-%d", key, lo, hi))
		}
		return v
	}
	c := loadConfig{
		users:   num("USERS", 10, 1, 1000),
		thinkMs: num("THINK_MS", 1000, 0, 60000),
		periodS: num("PERIOD_S", 60, 5, 3600),
		pattern: cmp.Or(os.Getenv("PATTERN"), "constant"),
	}
	if !slices.Contains([]string{"constant", "ramp", "spike", "wave"}, c.pattern) {
		errs = append(errs, fmt.Errorf("PATTERN must be constant, ramp, spike or wave"))
	}
	for _, part := range strings.Split(cmp.Or(os.Getenv("PATHS"), "/work"), ",") {
		path, w, hasW := strings.Cut(strings.TrimSpace(part), "=")
		weight := 1
		if hasW {
			weight, _ = strconv.Atoi(w)
		}
		if !strings.HasPrefix(path, "/") || weight < 1 || weight > 100 {
			errs = append(errs, fmt.Errorf("PATHS entry %q: want /path or /path=weight (1-100)", part))
			continue
		}
		for range weight {
			c.paths = append(c.paths, path)
		}
	}
	return c, errors.Join(errs...)
}

// active is how many virtual users run t seconds after start.
func (c loadConfig) active(t float64) int {
	p := float64(c.periodS)
	switch c.pattern {
	case "ramp": // 0 -> users over one period, then hold
		return int(math.Ceil(float64(c.users) * min(1, t/p)))
	case "spike": // a fifth of the users, with everyone for the last 10 s of each period
		if math.Mod(t, p) >= p-10 {
			return c.users
		}
		return max(1, c.users/5)
	case "wave": // 0 -> users -> 0 once per period
		return int(math.Round(float64(c.users) * (0.5 - 0.5*math.Cos(2*math.Pi*t/p))))
	}
	return c.users
}

// load runs virtual users against its peers. Each user loops: pick a path from the mix,
// GET it from the next peer, wait the think time. It logs throughput every 5 s.
func load(peers *peerSet) error {
	c, err := readLoadConfig()
	if err != nil {
		return err
	}
	log.Printf("load: %s, %d users, think %d ms, period %d s, paths %s", c.pattern, c.users, c.thinkMs, c.periodS, os.Getenv("PATHS"))
	hc := &http.Client{Timeout: 5 * time.Second}
	var next atomic.Uint64
	var mu sync.Mutex
	var lat []int // ms of each request since the last report
	var failed int

	user := func(ctx context.Context) {
		for ctx.Err() == nil {
			addrs := peers.list()
			if len(addrs) == 0 {
				sleep(ctx, time.Second)
				continue
			}
			start := time.Now()
			resp, err := hc.Get("http://" + addrs[next.Add(1)%uint64(len(addrs))] + c.paths[rand.IntN(len(c.paths))])
			ok := err == nil && resp.StatusCode < 400
			if err == nil {
				resp.Body.Close()
			}
			mu.Lock()
			lat = append(lat, int(time.Since(start).Milliseconds()))
			if !ok {
				failed++
			}
			mu.Unlock()
			sleep(ctx, time.Duration(c.thinkMs)*time.Millisecond)
		}
	}

	var stops []context.CancelFunc
	begin := time.Now()
	lastReport := begin
	for range time.Tick(250 * time.Millisecond) {
		want := c.active(time.Since(begin).Seconds())
		for len(stops) < want {
			ctx, stop := context.WithCancel(context.Background())
			stops = append(stops, stop)
			go user(ctx)
		}
		for len(stops) > want {
			stops[len(stops)-1]()
			stops = stops[:len(stops)-1]
		}
		if since := time.Since(lastReport); since >= 5*time.Second {
			mu.Lock()
			report := summary(len(stops), lat, failed, since)
			lat, failed = lat[:0], 0
			mu.Unlock()
			log.Print(report)
			lastReport = time.Now()
		}
	}
	return nil
}

func summary(users int, lat []int, failed int, over time.Duration) string {
	if len(lat) == 0 {
		return fmt.Sprintf("users=%d rps=0", users)
	}
	s := slices.Sorted(slices.Values(lat))
	at := func(p float64) int { return s[min(len(s)-1, int(p*float64(len(s))))] }
	return fmt.Sprintf("users=%d rps=%.1f errors=%d%% p50=%dms p99=%dms",
		users, float64(len(s))/over.Seconds(), failed*100/len(s), at(0.50), at(0.99))
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
