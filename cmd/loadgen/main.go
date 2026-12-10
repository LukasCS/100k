// Command loadgen opens many player connections to the lobby, sends pings and
// chat lines at a steady rate, measures each ping's round trip, and reports to
// the live graph once a second.
//
//	loadgen -n 100000 -procs 6 -src-count 10
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LukasCS/100k/internal/hist"
	"github.com/LukasCS/100k/internal/lobby"
	"github.com/LukasCS/100k/internal/proc"
	"github.com/LukasCS/100k/internal/ws"
)

// Result is what one run measured.
type Result struct {
	Target      int              `json:"target"`
	Connected   int64            `json:"connected"`   // connections open at the end of the ramp
	MostOpen    int64            `json:"mostOpen"`    // most open at one time
	Failed      int64            `json:"failed"`      // dials or handshakes that failed
	Dropped     int64            `json:"dropped"`     // connections the server closed during the hold
	Errors      map[string]int64 `json:"errors"`      // failure reasons, counted
	RampSeconds float64          `json:"rampSeconds"` // time from the first dial until all dials were done
	HoldSeconds float64          `json:"holdSeconds"`
	Pings       uint64           `json:"pings"`
	Chats       uint64           `json:"chatsSent"`
	ChatsGot    uint64           `json:"chatLinesReceived"`
	P50ms       float64          `json:"p50ms"`
	P90ms       float64          `json:"p90ms"`
	P99ms       float64          `json:"p99ms"`
	P999ms      float64          `json:"p999ms"`
	MaxMs       float64          `json:"maxMs"`
	Hist        []uint64         `json:"hist,omitempty"`
	FDLimit     uint64           `json:"fdLimitPerProcess"`
	Procs       int              `json:"procs"`
}

type client struct {
	c *ws.Conn
}

var (
	start    = time.Now()
	rtt      hist.H
	total    []uint64
	totalMu  sync.Mutex
	open     atomic.Int64
	mostOpen atomic.Int64
	failed   atomic.Int64
	dropped  atomic.Int64
	pings    atomic.Uint64
	chats    atomic.Uint64
	chatsGot atomic.Uint64
	holding  atomic.Bool
	errMu    sync.Mutex
	errs     = map[string]int64{}
)

func main() {
	url := flag.String("url", "ws://127.0.0.1:8080/ws", "lobby address")
	n := flag.Int("n", 1000, "connections to open")
	rate := flag.Int("rate", 4000, "new connections per second")
	ping := flag.Duration("ping", 10*time.Second, "each connection sends one message per this interval")
	chatShare := flag.Float64("chat", 0.1, "share of messages that are chat lines instead of pings")
	hold := flag.Duration("hold", 30*time.Second, "how long to hold all connections after the ramp")
	src := flag.String("src", "127.0.0.1", "first source address")
	srcCount := flag.Int("src-count", 1, "number of source addresses to use, counting up from -src (each gives about 60,000 ports)")
	report := flag.String("report", "http://127.0.0.1:8081/report", "where to post numbers once a second (empty = nowhere)")
	procs := flag.Int("procs", 1, "split the connections over this many processes (each process has its own open-file limit)")
	out := flag.String("out", "", "write the result as JSON to this file")
	id := flag.String("id", "loadgen", "name used in reports")
	child := flag.Bool("child", false, "internal: print the result for a parent process")
	flag.Parse()

	if *procs > 1 && !*child {
		res := runParent(*procs, *n, *rate, *srcCount, *src)
		finish(res, *out)
		return
	}
	soft, _ := lobby.RaiseFDLimit()
	if soft > 0 && uint64(*n)+50 > soft {
		log.Printf("warning: %d connections need more than the open-file limit of %d; use -procs", *n, soft)
	}
	res := run(*url, *n, *rate, *ping, *chatShare, *hold, *src, *srcCount, *report, *id)
	res.FDLimit = soft
	res.Procs = 1
	if *child {
		b, _ := json.Marshal(res)
		fmt.Println("RESULT " + string(b))
		return
	}
	finish(res, *out)
}

func noteErr(err error) {
	msg := err.Error()
	for _, k := range []string{"too many open files", "cannot assign requested address", "connection refused",
		"connection reset", "i/o timeout", "handshake refused", "EOF"} {
		if strings.Contains(msg, k) {
			msg = k
			break
		}
	}
	errMu.Lock()
	errs[msg]++
	errMu.Unlock()
}

func srcAddrs(first string, count int) []*net.TCPAddr {
	ip := net.ParseIP(first).To4()
	if ip == nil {
		log.Fatalf("bad -src %q", first)
	}
	var list []*net.TCPAddr
	for i := 0; i < count; i++ {
		a := make(net.IP, 4)
		copy(a, ip)
		a[3] += byte(i)
		list = append(list, &net.TCPAddr{IP: a})
	}
	return list
}

func run(url string, n, rate int, ping time.Duration, chatShare float64, hold time.Duration,
	src string, srcCount int, report, id string) Result {
	addrs := srcAddrs(src, srcCount)
	var mu sync.Mutex
	var clients []*client

	stopReport := make(chan struct{})
	if report != "" {
		go reporter(report, id, stopReport)
	}

	// Pingers: the interval is cut into 100 ms slots and each connection owns one
	// slot, so the messages are spread evenly instead of arriving in bursts.
	const workers = 8
	slots := int(ping / (100 * time.Millisecond))
	if slots < 1 {
		slots = 1
	}
	stopPing := make(chan struct{})
	var pingWG sync.WaitGroup
	for w := 0; w < workers; w++ {
		pingWG.Add(1)
		go func(w int) {
			defer pingWG.Done()
			t := time.NewTicker(100 * time.Millisecond)
			defer t.Stop()
			tick := 0
			var chatAcc float64
			for {
				select {
				case <-stopPing:
					return
				case <-t.C:
				}
				mu.Lock()
				list := clients
				mu.Unlock()
				for i := w; i < len(list); i += workers {
					if (i/workers)%slots != tick%slots {
						continue
					}
					c := list[i]
					chatAcc += chatShare
					var msg string
					if chatAcc >= 1 {
						chatAcc--
						msg = "c hello from " + strconv.Itoa(i)
						chats.Add(1)
					} else {
						msg = "p " + strconv.FormatInt(int64(time.Since(start)), 10)
						pings.Add(1)
					}
					c.c.WriteText(msg) // a closed connection fails here and is counted by its reader
				}
				tick++
			}
		}(w)
	}

	// Ramp: start dials at the given rate.
	rampStart := time.Now()
	var dialWG sync.WaitGroup
	interval := time.Second / time.Duration(max(rate, 1))
	batch := 1
	if interval < time.Millisecond {
		batch = int(time.Millisecond / interval)
		interval = time.Millisecond
	}
	t := time.NewTicker(interval)
	started := 0
	for started < n {
		<-t.C
		for b := 0; b < batch && started < n; b++ {
			i := started
			started++
			dialWG.Add(1)
			go func(i int) {
				d := &ws.Dialer{Timeout: 15 * time.Second}
				d.NetDialer.LocalAddr = addrs[i%len(addrs)]
				d.NetDialer.Control = dialControl
				c, err := d.Dial(url)
				if err != nil {
					failed.Add(1)
					noteErr(err)
					dialWG.Done()
					return
				}
				cl := &client{c: c}
				mu.Lock()
				clients = append(clients, cl)
				mu.Unlock()
				o := open.Add(1)
				for {
					m := mostOpen.Load()
					if o <= m || mostOpen.CompareAndSwap(m, o) {
						break
					}
				}
				dialWG.Done()
				readLoop(cl)
				open.Add(-1)
				if holding.Load() {
					dropped.Add(1)
				}
			}(i)
		}
	}
	t.Stop()
	dialWG.Wait()
	ramp := time.Since(rampStart)
	connected := open.Load()
	log.Printf("%s: ramp done in %.1f s: %d open, %d failed", id, ramp.Seconds(), connected, failed.Load())

	holding.Store(true)
	time.Sleep(hold)
	holding.Store(false)
	close(stopPing)
	pingWG.Wait()
	time.Sleep(300 * time.Millisecond) // let the last answers arrive

	close(stopReport)
	last := takeTotal()
	if report != "" {
		postReport(report, id, last, 0) // the last answers; the connections are about to close
	}
	totalMu.Lock()
	h := append([]uint64(nil), total...)
	totalMu.Unlock()
	mu.Lock()
	for _, c := range clients {
		c.c.Close()
	}
	mu.Unlock()

	errMu.Lock()
	e := map[string]int64{}
	for k, v := range errs {
		e[k] = v
	}
	errMu.Unlock()
	return Result{
		Target: n, Connected: connected, MostOpen: mostOpen.Load(), Failed: failed.Load(), Dropped: dropped.Load(),
		Errors: e, RampSeconds: ramp.Seconds(), HoldSeconds: hold.Seconds(), Pings: pings.Load(), Chats: chats.Load(),
		ChatsGot: chatsGot.Load(), Hist: h,
	}
}

func readLoop(cl *client) {
	for {
		_, msg, err := cl.c.ReadFrame()
		if err != nil {
			return
		}
		if len(msg) < 2 {
			continue
		}
		switch msg[0] {
		case 'o':
			if ns, err := strconv.ParseInt(string(msg[2:]), 10, 64); err == nil {
				rtt.Add(time.Since(start) - time.Duration(ns))
			}
		case 'm':
			chatsGot.Add(1)
		}
	}
}

// takeTotal moves the current window into the running total and returns the window.
func takeTotal() []uint64 {
	w := rtt.Take()
	totalMu.Lock()
	total = hist.Merge(total, w)
	totalMu.Unlock()
	return w
}

var httpc = &http.Client{Timeout: 2 * time.Second}

func postReport(url, id string, h []uint64, conns int64) {
	b, _ := json.Marshal(lobby.Report{ID: id, Connected: conns, Failed: failed.Load(), Hist: h})
	resp, err := httpc.Post(url, "application/json", bytes.NewReader(b))
	if err == nil {
		resp.Body.Close()
	}
}

func reporter(url, id string, stop <-chan struct{}) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			postReport(url, id, takeTotal(), open.Load())
		}
	}
}

func runParent(procs, n, rate, srcCount int, src string) Result {
	self, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	// Pass every flag the user set through to the children, then override the split ones.
	var passed []string
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "n", "rate", "procs", "out", "id", "src", "src-count", "child":
		default:
			passed = append(passed, "-"+f.Name+"="+f.Value.String())
		}
	})
	per := srcCount / procs
	if per < 1 {
		per = 1
	}
	base := net.ParseIP(src).To4()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var results []Result
	for p := 0; p < procs; p++ {
		share := n / procs
		if p < n%procs {
			share++
		}
		ip := make(net.IP, 4)
		copy(ip, base)
		ip[3] += byte((p * per) % 250)
		args := append([]string{"-child", "-n", strconv.Itoa(share), "-rate", strconv.Itoa(max(1, rate/procs)),
			"-src", ip.String(), "-src-count", strconv.Itoa(per), "-id", "loadgen-" + strconv.Itoa(p+1)}, passed...)
		cmd := exec.Command(self, args...)
		proc.DieWithParent(cmd)
		cmd.Stderr = os.Stderr
		outp, _ := cmd.StdoutPipe()
		if err := cmd.Start(); err != nil {
			log.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := bufio.NewScanner(outp)
			s.Buffer(make([]byte, 1<<20), 1<<20)
			for s.Scan() {
				line := s.Text()
				if strings.HasPrefix(line, "RESULT ") {
					var r Result
					if json.Unmarshal([]byte(line[7:]), &r) == nil {
						mu.Lock()
						results = append(results, r)
						mu.Unlock()
					}
				}
			}
			cmd.Wait()
		}()
	}
	wg.Wait()
	sum := Result{Target: n, Errors: map[string]int64{}, Procs: procs}
	for i, r := range results {
		sum.Connected += r.Connected
		sum.MostOpen += r.MostOpen // each process reached its own peak at about the same time
		sum.Failed += r.Failed
		sum.Dropped += r.Dropped
		sum.Pings += r.Pings
		sum.Chats += r.Chats
		sum.ChatsGot += r.ChatsGot
		sum.Hist = hist.Merge(sum.Hist, r.Hist)
		sum.RampSeconds = maxf(sum.RampSeconds, r.RampSeconds)
		sum.HoldSeconds = r.HoldSeconds
		if i == 0 || r.FDLimit < sum.FDLimit {
			sum.FDLimit = r.FDLimit
		}
		for k, v := range r.Errors {
			sum.Errors[k] += v
		}
	}
	if len(results) != procs {
		log.Printf("warning: only %d of %d load processes returned a result", len(results), procs)
	}
	return sum
}

func maxf(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func finish(r Result, out string) {
	if r.Hist != nil {
		ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
		r.P50ms = ms(hist.Quantile(r.Hist, .5))
		r.P90ms = ms(hist.Quantile(r.Hist, .9))
		r.P99ms = ms(hist.Quantile(r.Hist, .99))
		r.P999ms = ms(hist.Quantile(r.Hist, .999))
		r.MaxMs = ms(hist.Quantile(r.Hist, 1))
	}
	h := r.Hist
	r.Hist = nil
	keys := make([]string, 0, len(r.Errors))
	for k := range r.Errors {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fmt.Printf("target %d, connected %d, most open %d, failed %d, dropped during hold %d\n",
		r.Target, r.Connected, r.MostOpen, r.Failed, r.Dropped)
	for _, k := range keys {
		fmt.Printf("  failure %q: %d\n", k, r.Errors[k])
	}
	fmt.Printf("ramp %.1f s, hold %.0f s, %d pings answered of %d sent, %d chat lines sent, %d chat lines received\n",
		r.RampSeconds, r.HoldSeconds, hist.Count(h), r.Pings, r.Chats, r.ChatsGot)
	fmt.Printf("round trip: p50 %.2f ms, p90 %.2f ms, p99 %.2f ms, p99.9 %.2f ms, max %.2f ms\n",
		r.P50ms, r.P90ms, r.P99ms, r.P999ms, r.MaxMs)
	if out != "" {
		r.Hist = h
		b, _ := json.MarshalIndent(r, "", "  ")
		if err := os.WriteFile(out, b, 0o644); err != nil {
			log.Fatal(err)
		}
	}
}
