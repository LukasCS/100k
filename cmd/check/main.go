// Command check builds the server and the load generator, runs them together,
// and verifies what the players and the live graph report. It stops every
// process it started before it exits, also when a check fails.
//
//	go run ./cmd/check                       quick check: 4,000 players, one server process
//	go run ./cmd/check -server-procs 3       the same through three processes sharing one port (Linux)
//	go run ./cmd/check -n 100000 -server-procs 6 -load-procs 6 -src-count 10 -hold 60s \
//	    -record docs/recording.json -out results/run.json
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/LukasCS/100k/internal/lobby"
	"github.com/LukasCS/100k/internal/proc"
)

type result struct {
	Target    int              `json:"target"`
	Connected int64            `json:"connected"`
	Failed    int64            `json:"failed"`
	Dropped   int64            `json:"dropped"`
	Errors    map[string]int64 `json:"errors"`
	Pings     uint64           `json:"pings"`
	Chats     uint64           `json:"chatsSent"`
	ChatsGot  uint64           `json:"chatLinesReceived"`
	P50ms     float64          `json:"p50ms"`
	P99ms     float64          `json:"p99ms"`
	MaxMs     float64          `json:"maxMs"`
	Hist      []uint64         `json:"hist"`
	Ramp      float64          `json:"rampSeconds"`
}

var failures, passes int

func check(ok bool, format string, a ...any) {
	if ok {
		passes++
		fmt.Printf("  pass  "+format+"\n", a...)
	} else {
		failures++
		fmt.Printf("  FAIL  "+format+"\n", a...)
	}
}

func main() {
	n := flag.Int("n", 4000, "players to connect")
	serverProcs := flag.Int("server-procs", 1, "server processes")
	loadProcs := flag.Int("load-procs", 1, "load generator processes")
	srcCount := flag.Int("src-count", 1, "source addresses for the load generator")
	rate := flag.Int("rate", 4000, "new connections per second")
	ping := flag.Duration("ping", 5*time.Second, "each player sends one message per this interval")
	hold := flag.Duration("hold", 10*time.Second, "how long all players stay connected")
	record := flag.String("record", "", "save the live graph history of the run to this file")
	out := flag.String("out", "", "save the load generator result to this file")
	port := flag.Int("port", 18080, "player port; the graph uses the next one")
	title := flag.String("title", "", "title stored in the recording")
	flag.Parse()

	code := run(*n, *serverProcs, *loadProcs, *srcCount, *rate, *ping, *hold, *record, *out, *port, *title)
	fmt.Printf("\n%d passed, %d failed\n", passes, failures)
	os.Exit(code)
}

func run(n, serverProcs, loadProcs, srcCount, rate int, ping, hold time.Duration, record, out string, port int, title string) int {
	dir, err := os.MkdirTemp("", "100k-check-")
	if err != nil {
		fmt.Println(err)
		return 2
	}
	defer os.RemoveAll(dir)
	exe := ""
	if runtime.GOOS == "windows" {
		exe = ".exe"
	}
	lobbyBin, loadBin := filepath.Join(dir, "lobby"+exe), filepath.Join(dir, "loadgen"+exe)
	for bin, pkg := range map[string]string{lobbyBin: "./cmd/lobby", loadBin: "./cmd/loadgen"} {
		b := exec.Command("go", "build", "-o", bin, pkg)
		b.Stdout, b.Stderr = os.Stdout, os.Stderr
		if err := b.Run(); err != nil {
			fmt.Println("build failed:", err)
			return 2
		}
	}
	addr := ":" + strconv.Itoa(port)
	dash := "127.0.0.1:" + strconv.Itoa(port+1)
	logf, _ := os.Create(filepath.Join(dir, "lobby.log"))
	srv := exec.Command(lobbyBin, "-addr", addr, "-dash", dash, "-procs", strconv.Itoa(serverProcs))
	srv.Stdout, srv.Stderr = logf, logf
	proc.DieWithParent(srv)
	if err := srv.Start(); err != nil {
		fmt.Println(err)
		return 2
	}
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		if runtime.GOOS == "windows" {
			srv.Process.Kill()
		} else {
			srv.Process.Signal(os.Interrupt)
		}
		done := make(chan struct{})
		go func() { srv.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			srv.Process.Kill()
			<-done
		}
	}
	defer stop()
	defer func() {
		if failures > 0 {
			logf.Seek(0, 0)
			b, _ := io.ReadAll(logf)
			lines := strings.Split(strings.TrimSpace(string(b)), "\n")
			if len(lines) > 20 {
				lines = lines[len(lines)-20:]
			}
			fmt.Println("last lines of the server log:\n  " + strings.Join(lines, "\n  "))
		}
	}()

	base := "http://" + dash
	if !waitUntil(15*time.Second, func() bool {
		var s struct{ Sample lobby.Sample }
		return getJSON(base+"/stats", &s) == nil && s.Sample.Procs == serverProcs
	}) {
		check(false, "the server starts with %d process(es) answering", serverProcs)
		return 1
	}
	check(true, "the server starts with %d process(es) answering", serverProcs)
	runStart := time.Now()

	page, err := get(base + "/")
	check(err == nil && strings.Contains(page, "<title>100k"), "the live graph page is served")

	resFile := filepath.Join(dir, "result.json")
	lg := exec.Command(loadBin, "-url", "ws://127.0.0.1"+addr+"/ws", "-report", base+"/report",
		"-n", strconv.Itoa(n), "-rate", strconv.Itoa(rate), "-ping", ping.String(), "-hold", hold.String(),
		"-procs", strconv.Itoa(loadProcs), "-src-count", strconv.Itoa(srcCount), "-out", resFile)
	lg.Stdout, lg.Stderr = os.Stdout, os.Stderr
	proc.DieWithParent(lg)
	fmt.Printf("load: %d players, %d load process(es), %d source address(es), hold %v\n", n, loadProcs, srcCount, hold)
	if err := lg.Run(); err != nil {
		check(false, "the load generator runs: %v", err)
		return 1
	}
	var r result
	b, _ := os.ReadFile(resFile)
	if err := json.Unmarshal(b, &r); err != nil {
		check(false, "the load generator wrote its result: %v", err)
		return 1
	}
	answered := uint64(0)
	for _, v := range r.Hist {
		answered += v
	}
	check(r.Connected == int64(n), "all %d players connected (got %d)", n, r.Connected)
	check(r.Failed == 0, "no connection failed (got %d: %v)", r.Failed, r.Errors)
	check(r.Dropped == 0, "no player was dropped while holding (got %d)", r.Dropped)
	check(r.Pings > 0 && answered == r.Pings, "every ping was answered (%d of %d)", answered, r.Pings)
	want := r.Chats * (lobby.RoomSize - 1)
	if n%lobby.RoomSize == 0 && serverProcs == 1 {
		check(r.ChatsGot == want, "every chat line reached the other %d players in its room (%d of %d)",
			lobby.RoomSize-1, r.ChatsGot, want)
	} else {
		// With several processes each one fills its own rooms, so up to one room per
		// process is not full and its chat lines reach fewer than 7 players.
		check(r.ChatsGot <= want && float64(r.ChatsGot) >= 0.98*float64(want),
			"chat lines reached their rooms; at most one room per process is not full (%d of at most %d)", r.ChatsGot, want)
	}

	// Let the server see everyone leave, then read the graph's history.
	var last lobby.Sample
	gone := waitUntil(20*time.Second, func() bool {
		var s struct{ Sample lobby.Sample }
		if getJSON(base+"/stats", &s) != nil {
			return false
		}
		last = s.Sample
		return s.Sample.Conns == 0 && s.Sample.Rooms == 0
	})
	check(gone, "after the players leave the server holds 0 connections and 0 rooms (now %d, %d)", last.Conns, last.Rooms)
	var hist struct {
		Samples []lobby.Sample
	}
	if err := getJSON(base+"/history", &hist); err != nil {
		check(false, "the graph history can be read: %v", err)
		return 1
	}
	var samples []lobby.Sample
	for _, s := range hist.Samples {
		if s.T >= runStart.Add(-2*time.Second).UnixMilli() {
			samples = append(samples, s)
		}
	}
	var peak, clientsPeak int64
	var pingsSeen uint64
	var rssAtPeak float64
	for _, s := range samples {
		if s.Conns > peak {
			peak, rssAtPeak = s.Conns, s.RSSMB
		}
		if s.Clients > clientsPeak {
			clientsPeak = s.Clients
		}
		pingsSeen += s.Pings
	}
	check(peak == int64(n), "the graph shows %d open connections at its peak (got %d)", n, peak)
	check(clientsPeak == int64(n), "the graph shows the load generator's %d players (got %d)", n, clientsPeak)
	check(pingsSeen == answered, "the graph's latency line counts every answered ping (%d of %d)", pingsSeen, answered)
	check(last.SlowDrops == 0 && last.Refused == 0, "the server dropped no slow player and refused none (%d, %d)", last.SlowDrops, last.Refused)
	stop()

	fmt.Printf("\nmeasured: %d connections at once, server RSS %.0f MB at that second (%.1f KB per connection), "+
		"round trip p50 %.2f ms, p99 %.2f ms, max %.2f ms, ramp %.1f s\n",
		peak, rssAtPeak, rssAtPeak*1024/float64(max(peak, 1)), r.P50ms, r.P99ms, r.MaxMs, r.Ramp)

	if record != "" {
		if title == "" {
			title = fmt.Sprintf("A recorded run: %d players held for %v, %d server process(es).", n, hold, serverProcs)
		}
		writeJSON(record, map[string]any{"title": title, "samples": samples})
		fmt.Println("recording written to", record)
	}
	if out != "" {
		writeJSON(out, json.RawMessage(b))
		fmt.Println("result written to", out)
	}
	if failures > 0 {
		return 1
	}
	return 0
}

func writeJSON(path string, v any) {
	os.MkdirAll(filepath.Dir(path), 0o755)
	b, _ := json.MarshalIndent(v, "", " ")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		check(false, "write %s: %v", path, err)
	}
}

func get(url string) (string, error) {
	c := &http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

func getJSON(url string, v any) error {
	s, err := get(url)
	if err != nil {
		return err
	}
	return json.Unmarshal([]byte(s), v)
}

func waitUntil(d time.Duration, f func() bool) bool {
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if f() {
			return true
		}
		time.Sleep(250 * time.Millisecond)
	}
	return false
}
