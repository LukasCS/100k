package lobby

import (
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/LukasCS/100k/internal/hist"
)

// Sample is one second of the live graph.
type Sample struct {
	T          int64   `json:"t"` // unix milliseconds
	Procs      int     `json:"procs"`
	Conns      int64   `json:"conns"`
	Peak       int64   `json:"peak"`
	Rooms      int64   `json:"rooms"`
	Goroutines int     `json:"goroutines"`
	HeapMB     float64 `json:"heapMB"`
	RSSMB      float64 `json:"rssMB"`
	InPerSec   float64 `json:"inPerSec"`
	OutPerSec  float64 `json:"outPerSec"`
	Pings      uint64  `json:"pings"` // round trips the load generator measured in this second
	P50ms      float64 `json:"p50ms"`
	P99ms      float64 `json:"p99ms"`
	MaxMs      float64 `json:"maxMs"`
	Refused    uint64  `json:"refused"`
	SlowDrops  uint64  `json:"slowDrops"`
	AcceptErrs uint64  `json:"acceptErrs"`
	Clients    int64   `json:"clients"` // connections the load generator says are open
	FDLimit    uint64  `json:"fdLimit"` // per process
}

// Report is what a load generator process posts once a second.
type Report struct {
	ID        string   `json:"id"`
	Connected int64    `json:"connected"`
	Failed    int64    `json:"failed"`
	Hist      []uint64 `json:"hist"` // round trips since its previous report
}

// Source returns the summed stats of all server processes and how many there are.
type Source func() (ProcStats, int)

// Dashboard keeps the history for the live graph and serves the page.
type Dashboard struct {
	src     Source
	WSPort  string
	page    []byte
	mu      sync.Mutex
	history []Sample
	window  []uint64
	total   []uint64
	clients map[string]int64
	prev    ProcStats
	prevT   time.Time
	peak    int64
}

// MaxHistory is how many seconds the dashboard keeps.
const MaxHistory = 3600

// NewDashboard returns a dashboard that samples src once a second.
func NewDashboard(src Source, page []byte, wsPort string) *Dashboard {
	return &Dashboard{src: src, page: page, WSPort: wsPort, clients: map[string]int64{}}
}

// Run samples once a second until stop is closed.
func (d *Dashboard) Run(stop <-chan struct{}) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	d.SampleNow()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			d.SampleNow()
		}
	}
}

func ms(x time.Duration) float64 { return float64(x) / float64(time.Millisecond) }

// SampleNow takes one sample.
func (d *Dashboard) SampleNow() Sample {
	ps, procs := d.src()
	now := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	s := Sample{
		T: now.UnixMilli(), Procs: procs, Conns: ps.Conns, Peak: ps.Peak, Rooms: ps.Rooms,
		Goroutines: ps.Goroutines, HeapMB: ps.HeapMB, RSSMB: ps.RSSMB,
		Refused: ps.Refused, SlowDrops: ps.SlowDrops, AcceptErrs: ps.AcceptErrs, FDLimit: ps.FDLimit,
	}
	if !d.prevT.IsZero() {
		dt := now.Sub(d.prevT).Seconds()
		if ps.MsgsIn >= d.prev.MsgsIn && ps.MsgsOut >= d.prev.MsgsOut {
			s.InPerSec = float64(ps.MsgsIn-d.prev.MsgsIn) / dt
			s.OutPerSec = float64(ps.MsgsOut-d.prev.MsgsOut) / dt
		}
	}
	d.prev, d.prevT = ps, now
	if ps.Conns > d.peak {
		d.peak = ps.Conns
	}
	s.Peak = d.peak // the most connections open at one sample, over all processes
	if n := hist.Count(d.window); n > 0 {
		s.Pings = n
		s.P50ms = ms(hist.Quantile(d.window, 0.50))
		s.P99ms = ms(hist.Quantile(d.window, 0.99))
		s.MaxMs = ms(hist.Quantile(d.window, 1))
	}
	d.window = nil
	for _, c := range d.clients {
		s.Clients += c
	}
	d.history = append(d.history, s)
	if len(d.history) > MaxHistory {
		d.history = d.history[len(d.history)-MaxHistory:]
	}
	return s
}

// Handler serves the page, /stats, /history, /latency and /report.
func (d *Dashboard) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(d.page)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		var s Sample
		if n := len(d.history); n > 0 {
			s = d.history[n-1]
		}
		d.mu.Unlock()
		writeJSON(w, map[string]any{"wsPort": d.WSPort, "sample": s})
	})
	mux.HandleFunc("GET /history", func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		h := append([]Sample(nil), d.history...)
		d.mu.Unlock()
		writeJSON(w, map[string]any{"wsPort": d.WSPort, "samples": h})
	})
	mux.HandleFunc("GET /latency", func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		t := append([]uint64(nil), d.total...)
		d.mu.Unlock()
		writeJSON(w, map[string]any{
			"count": hist.Count(t), "p50ms": ms(hist.Quantile(t, .5)), "p90ms": ms(hist.Quantile(t, .9)),
			"p99ms": ms(hist.Quantile(t, .99)), "p999ms": ms(hist.Quantile(t, .999)), "maxMs": ms(hist.Quantile(t, 1)),
		})
	})
	mux.HandleFunc("POST /report", func(w http.ResponseWriter, r *http.Request) {
		var rep Report
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&rep); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		d.mu.Lock()
		d.window = hist.Merge(d.window, rep.Hist)
		d.total = hist.Merge(d.total, rep.Hist)
		d.clients[rep.ID] = rep.Connected
		d.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(v)
}

// Sum adds the stats of several processes. Memory and goroutines are summed,
// the open-file limit is the smallest one.
func Sum(list []ProcStats) ProcStats {
	var s ProcStats
	sort.Slice(list, func(i, j int) bool { return list[i].PID < list[j].PID })
	for i, p := range list {
		s.Conns += p.Conns
		s.Peak += p.Peak
		s.Rooms += p.Rooms
		s.Joins += p.Joins
		s.Leaves += p.Leaves
		s.MsgsIn += p.MsgsIn
		s.MsgsOut += p.MsgsOut
		s.Refused += p.Refused
		s.SlowDrops += p.SlowDrops
		s.AcceptErrs += p.AcceptErrs
		s.Goroutines += p.Goroutines
		s.HeapMB += p.HeapMB
		s.RSSMB += p.RSSMB
		if i == 0 || p.FDLimit < s.FDLimit {
			s.FDLimit = p.FDLimit
		}
	}
	return s
}
