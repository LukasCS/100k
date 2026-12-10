// Command lobby runs the game lobby server and its live graph.
//
//	lobby                      one process: players on :8080, graph on :8081
//	lobby -procs 6             six processes share port 8080 (Linux), graph on :8081
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/LukasCS/100k/internal/lobby"
	"github.com/LukasCS/100k/internal/proc"
	"github.com/LukasCS/100k/internal/web"
)

func main() {
	addr := flag.String("addr", ":8080", "address for player connections")
	dash := flag.String("dash", ":8081", "address for the live graph and its data")
	procs := flag.Int("procs", 1, "server processes sharing the player port (more than 1 needs Linux)")
	child := flag.Bool("child", false, "internal: run as one process of a fleet")
	maxConns := flag.Int64("max", 0, "refuse new players above this many open connections (0 = no limit)")
	flag.Parse()

	soft, hard := lobby.RaiseFDLimit()
	if soft > 0 {
		log.Printf("open-file limit %d (hard limit %d)", soft, hard)
	}
	if *procs > 1 && !*child {
		runFleet(*addr, *dash, *procs)
		return
	}
	hub := lobby.NewHub()
	hub.MaxConns = *maxConns
	ln, err := lobby.Listen(*addr, *child)
	if err != nil {
		log.Fatal(err)
	}
	go func() { log.Fatal(hub.Serve(ln)) }()
	if *child {
		// A fleet process only reports its own numbers; the parent draws the graph.
		mux := http.NewServeMux()
		mux.HandleFunc("GET /proc", func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(hub.Snapshot())
		})
		log.Fatal(http.ListenAndServe(*dash, mux))
	}
	d := lobby.NewDashboard(func() (lobby.ProcStats, int) { return hub.Snapshot(), 1 }, web.Page, port(*addr))
	go d.Run(nil)
	log.Printf("players on %s, live graph on %s", *addr, link(*dash))
	log.Fatal(http.ListenAndServe(*dash, d.Handler()))
}

func port(addr string) string {
	_, p, err := net.SplitHostPort(addr)
	if err != nil {
		return "8080"
	}
	return p
}

func link(dash string) string {
	if strings.HasPrefix(dash, ":") {
		return "http://localhost" + dash + "/"
	}
	return "http://" + dash + "/"
}

func runFleet(addr, dash string, n int) {
	if !lobby.ReusePortSupported {
		log.Fatal("-procs above 1 needs Linux (SO_REUSEPORT); run one process instead")
	}
	self, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	var children []*exec.Cmd
	var procAddrs []string
	for i := 0; i < n; i++ {
		pa := "127.0.0.1:" + strconv.Itoa(19100+i)
		cmd := exec.Command(self, "-child", "-addr", addr, "-dash", pa)
		proc.DieWithParent(cmd)
		out, _ := cmd.StdoutPipe()
		cmd.Stderr = cmd.Stdout
		if err := cmd.Start(); err != nil {
			log.Fatal(err)
		}
		go prefix(out, fmt.Sprintf("[server %d] ", i+1))
		children = append(children, cmd)
		procAddrs = append(procAddrs, pa)
	}
	var exited sync.WaitGroup
	exited.Add(len(children))
	stopAll := func() {
		for _, c := range children {
			c.Process.Signal(syscall.SIGTERM)
		}
		done := make(chan struct{})
		go func() { exited.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			for _, c := range children {
				c.Process.Kill()
			}
		}
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() { <-sig; stopAll(); os.Exit(0) }()
	go func() {
		for i, c := range children {
			if err := c.Wait(); err != nil && !strings.Contains(err.Error(), "terminated") {
				log.Printf("server %d ended: %v", i+1, err)
			}
			exited.Done()
		}
	}()

	client := &http.Client{Timeout: 900 * time.Millisecond}
	src := func() (lobby.ProcStats, int) {
		var mu sync.Mutex
		var list []lobby.ProcStats
		var wg sync.WaitGroup
		for _, pa := range procAddrs {
			wg.Add(1)
			go func(pa string) {
				defer wg.Done()
				resp, err := client.Get("http://" + pa + "/proc")
				if err != nil {
					return
				}
				defer resp.Body.Close()
				var ps lobby.ProcStats
				if json.NewDecoder(resp.Body).Decode(&ps) == nil {
					mu.Lock()
					list = append(list, ps)
					mu.Unlock()
				}
			}(pa)
		}
		wg.Wait()
		s := lobby.Sum(list)
		s.RSSMB += lobby.RSSMB() // the parent process itself
		return s, len(list)
	}
	d := lobby.NewDashboard(src, web.Page, port(addr))
	go d.Run(nil)
	log.Printf("%d server processes share %s, live graph on %s", n, addr, link(dash))
	err = http.ListenAndServe(dash, d.Handler())
	stopAll()
	log.Fatal(err)
}

func prefix(r io.Reader, p string) {
	s := bufio.NewScanner(r)
	for s.Scan() {
		log.Print(p + s.Text())
	}
}
