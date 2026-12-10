package lobby

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LukasCS/100k/internal/hist"
	"github.com/LukasCS/100k/internal/ws"
)

type player struct {
	c    *ws.Conn
	id   string
	room string
	in   chan string
}

// startHub runs a hub the way the lobby command does: its own accept loop.
func startHub(t *testing.T) (*Hub, string) {
	t.Helper()
	h := NewHub()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go h.Serve(ln)
	t.Cleanup(func() { ln.Close() })
	return h, "ws://" + ln.Addr().String() + "/ws"
}

func TestTheHubAlsoWorksBehindNetHTTP(t *testing.T) {
	h := NewHub()
	srv := httptest.NewServer(h)
	defer srv.Close()
	p := connect(t, "ws://"+strings.TrimPrefix(srv.URL, "http://")+"/ws")
	p.c.WriteText("p 7")
	if msgs := p.drain(300 * time.Millisecond); len(msgs) != 1 || msgs[0] != "o 7" {
		t.Fatalf("got %q", msgs)
	}
	if h.Conns.Load() != 1 {
		t.Fatalf("conns %d", h.Conns.Load())
	}
}

func TestPlainHTTPGetsA400AndIsNotCounted(t *testing.T) {
	h, url := startHub(t)
	resp, err := http.Get("http://" + strings.TrimPrefix(url, "ws://"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || h.Conns.Load() != 0 || h.Joins.Load() != 0 {
		t.Fatalf("status %d, conns %d, joins %d", resp.StatusCode, h.Conns.Load(), h.Joins.Load())
	}
}

func connect(t *testing.T, url string) *player {
	t.Helper()
	c, err := (&ws.Dialer{}).Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	p := &player{c: c, in: make(chan string, 64)}
	_, msg, err := c.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Sscanf(string(msg), "w %s %s", &p.id, &p.room); err != nil {
		t.Fatalf("welcome %q: %v", msg, err)
	}
	go func() {
		defer close(p.in)
		for {
			_, m, err := c.ReadFrame()
			if err != nil {
				return
			}
			p.in <- string(m)
		}
	}()
	t.Cleanup(func() { c.Close() })
	return p
}

// drain returns everything the player received within d.
func (p *player) drain(d time.Duration) []string {
	var got []string
	deadline := time.After(d)
	for {
		select {
		case m, ok := <-p.in:
			if !ok {
				return got
			}
			got = append(got, m)
		case <-deadline:
			return got
		}
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestPlayersFillRoomsOfEight(t *testing.T) {
	h, url := startHub(t)
	rooms := map[string]int{}
	for i := 0; i < 20; i++ {
		rooms[connect(t, url).room]++
	}
	var sizes []int
	for _, n := range rooms {
		sizes = append(sizes, n)
	}
	if len(rooms) != 3 || h.Rooms.Load() != 3 || h.Conns.Load() != 20 {
		t.Fatalf("rooms %v (hub says %d), conns %d", rooms, h.Rooms.Load(), h.Conns.Load())
	}
	full := 0
	for _, n := range sizes {
		if n == RoomSize {
			full++
		}
	}
	if full != 2 {
		t.Fatalf("room sizes %v, want two full rooms and one with 4", sizes)
	}
}

func TestChatReachesTheOtherSevenInTheRoomOnly(t *testing.T) {
	_, url := startHub(t)
	var ps []*player
	for i := 0; i < 2*RoomSize; i++ {
		ps = append(ps, connect(t, url))
	}
	for _, p := range ps {
		p.drain(100 * time.Millisecond) // join notices
	}
	speaker := ps[0]
	if err := speaker.c.WriteText("c hola sala"); err != nil {
		t.Fatal(err)
	}
	want := "m " + speaker.id + " hola sala"
	got := 0
	for _, p := range ps[1:] {
		msgs := p.drain(200 * time.Millisecond)
		heard := len(msgs) == 1 && msgs[0] == want
		if heard != (p.room == speaker.room) {
			t.Fatalf("player in room %s (speaker in %s) got %q", p.room, speaker.room, msgs)
		}
		if heard {
			got++
		}
	}
	if got != RoomSize-1 {
		t.Fatalf("%d players heard the chat, want %d", got, RoomSize-1)
	}
	if msgs := speaker.drain(100 * time.Millisecond); len(msgs) != 0 {
		t.Fatalf("speaker got its own line back: %q", msgs)
	}
}

func TestPingIsEchoedAsO(t *testing.T) {
	_, url := startHub(t)
	p := connect(t, url)
	p.c.WriteText("p 12345")
	if msgs := p.drain(300 * time.Millisecond); len(msgs) != 1 || msgs[0] != "o 12345" {
		t.Fatalf("got %q", msgs)
	}
}

func TestLeavingFreesTheSeatAndTellsTheRoom(t *testing.T) {
	h, url := startHub(t)
	var ps []*player
	for i := 0; i < RoomSize; i++ {
		ps = append(ps, connect(t, url))
	}
	for _, p := range ps {
		p.drain(100 * time.Millisecond)
	}
	gone := ps[3]
	gone.c.Close()
	for i, p := range ps {
		if i == 3 {
			continue
		}
		if msgs := p.drain(300 * time.Millisecond); len(msgs) != 1 || msgs[0] != "l "+gone.id {
			t.Fatalf("player %d got %q", i, msgs)
		}
	}
	waitFor(t, "the hub to count the leave", func() bool { return h.Conns.Load() == RoomSize-1 })
	next := connect(t, url)
	if next.room != gone.room {
		t.Fatalf("new player went to room %s, the free seat is in room %s", next.room, gone.room)
	}
	if h.Rooms.Load() != 1 {
		t.Fatalf("rooms %d", h.Rooms.Load())
	}
}

func TestEmptyRoomsAreRemoved(t *testing.T) {
	h, url := startHub(t)
	var ps []*player
	for i := 0; i < 3*RoomSize; i++ {
		ps = append(ps, connect(t, url))
	}
	for _, p := range ps {
		p.c.Close()
	}
	waitFor(t, "every player to leave", func() bool { return h.Conns.Load() == 0 })
	if h.Rooms.Load() != 0 || len(h.open) != 0 {
		t.Fatalf("rooms %d, open list %d", h.Rooms.Load(), len(h.open))
	}
	if h.Peak.Load() != 3*RoomSize {
		t.Fatalf("peak %d", h.Peak.Load())
	}
}

func TestManyPlayersAtOnceKeepCountsRight(t *testing.T) {
	h, url := startHub(t)
	const n = 1000
	var wg sync.WaitGroup
	conns := make([]*ws.Conn, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, err := (&ws.Dialer{}).Dial(url)
			if err != nil {
				t.Error(err)
				return
			}
			conns[i] = c
			go func() {
				for {
					if _, _, err := c.ReadFrame(); err != nil {
						return
					}
				}
			}()
		}(i)
	}
	wg.Wait()
	waitFor(t, "all players to join", func() bool { return h.Conns.Load() == n })
	if want := int64((n + RoomSize - 1) / RoomSize); h.Rooms.Load() != want {
		t.Fatalf("rooms %d, want %d", h.Rooms.Load(), want)
	}
	h.mu.Lock()
	for _, r := range h.open {
		if len(r.members) > RoomSize {
			t.Errorf("room %d has %d players", r.ID, len(r.members))
		}
	}
	h.mu.Unlock()
	for _, c := range conns {
		if c != nil {
			c.Close()
		}
	}
	waitFor(t, "all players to leave", func() bool { return h.Conns.Load() == 0 && h.Rooms.Load() == 0 })
}

func TestMaxConnsRefusesExtraPlayers(t *testing.T) {
	h, url := startHub(t)
	h.MaxConns = 2
	connect(t, url)
	connect(t, url)
	if _, err := (&ws.Dialer{}).Dial(url); err == nil {
		t.Fatal("third player was let in")
	}
	if h.Refused.Load() != 1 {
		t.Fatalf("refused %d", h.Refused.Load())
	}
}

func TestDashboardMergesReportsIntoTheSample(t *testing.T) {
	conns := int64(0)
	d := NewDashboard(func() (ProcStats, int) { return ProcStats{Conns: conns, MsgsIn: uint64(conns)}, 1 }, []byte("<html>"), "8080")
	srv := httptest.NewServer(d.Handler())
	defer srv.Close()
	var h hist.H
	for i := 0; i < 100; i++ {
		h.Add(time.Duration(i+1) * time.Millisecond)
	}
	for _, id := range []string{"a", "b"} {
		b, _ := json.Marshal(Report{ID: id, Connected: 50, Hist: h.Snapshot()})
		resp, err := http.Post(srv.URL+"/report", "application/json", bytes.NewReader(b))
		if err != nil || resp.StatusCode != http.StatusNoContent {
			t.Fatalf("report: %v %v", err, resp)
		}
	}
	conns = 7
	s := d.SampleNow()
	if s.Pings != 200 || s.Clients != 100 || s.Conns != 7 || s.Peak != 7 {
		t.Fatalf("sample %+v", s)
	}
	if s.P50ms < 50 || s.P50ms > 53 || s.P99ms < 99 || s.P99ms > 104 {
		t.Fatalf("p50 %.2f p99 %.2f", s.P50ms, s.P99ms)
	}
	conns = 3
	s = d.SampleNow()
	if s.Pings != 0 || s.Peak != 7 || s.Conns != 3 {
		t.Fatalf("second sample %+v", s)
	}
	resp, err := http.Get(srv.URL + "/history")
	if err != nil {
		t.Fatal(err)
	}
	var hj struct{ Samples []Sample }
	json.NewDecoder(resp.Body).Decode(&hj)
	resp.Body.Close()
	if len(hj.Samples) != 2 {
		t.Fatalf("history has %d samples", len(hj.Samples))
	}
}

func TestSumAddsProcessesAndKeepsTheSmallestFileLimit(t *testing.T) {
	s := Sum([]ProcStats{{PID: 2, Conns: 10, RSSMB: 5, FDLimit: 300}, {PID: 1, Conns: 15, RSSMB: 7, FDLimit: 200}})
	if s.Conns != 25 || s.RSSMB != 12 || s.FDLimit != 200 {
		t.Fatalf("%+v", s)
	}
}
