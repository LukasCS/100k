package lobby

import (
	"bufio"
	"os"
	"runtime"
	"strconv"
	"strings"
)

// ProcStats is what one server process reports about itself.
type ProcStats struct {
	PID        int     `json:"pid"`
	Conns      int64   `json:"conns"`
	Peak       int64   `json:"peak"`
	Rooms      int64   `json:"rooms"`
	Joins      uint64  `json:"joins"`
	Leaves     uint64  `json:"leaves"`
	MsgsIn     uint64  `json:"msgsIn"`
	MsgsOut    uint64  `json:"msgsOut"`
	Refused    uint64  `json:"refused"`
	SlowDrops  uint64  `json:"slowDrops"`
	AcceptErrs uint64  `json:"acceptErrs"`
	Goroutines int     `json:"goroutines"`
	HeapMB     float64 `json:"heapMB"`
	RSSMB      float64 `json:"rssMB"`
	FDLimit    uint64  `json:"fdLimit"`
}

// Snapshot reads the hub counters and this process's memory.
func (h *Hub) Snapshot() ProcStats {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ProcStats{
		PID:        os.Getpid(),
		Conns:      h.Conns.Load(),
		Peak:       h.Peak.Load(),
		Rooms:      h.Rooms.Load(),
		Joins:      h.Joins.Load(),
		Leaves:     h.Leaves.Load(),
		MsgsIn:     h.MsgsIn.Load(),
		MsgsOut:    h.MsgsOut.Load(),
		Refused:    h.Refused.Load(),
		SlowDrops:  h.SlowDrops.Load(),
		AcceptErrs: h.AcceptErrs.Load(),
		Goroutines: runtime.NumGoroutine(),
		HeapMB:     float64(ms.HeapAlloc) / (1 << 20),
		RSSMB:      RSSMB(),
		FDLimit:    FDLimit(),
	}
}

// RSSMB returns the resident memory of this process in MB. It reads
// /proc/self/status where that exists and falls back to what the Go runtime
// got from the system.
func RSSMB() float64 {
	if f, err := os.Open("/proc/self/status"); err == nil {
		defer f.Close()
		s := bufio.NewScanner(f)
		for s.Scan() {
			line := s.Text()
			if strings.HasPrefix(line, "VmRSS:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if kb, err := strconv.ParseFloat(fields[1], 64); err == nil {
						return kb / 1024
					}
				}
			}
		}
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return float64(ms.Sys) / (1 << 20)
}
