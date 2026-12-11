# 100k

A game lobby server in Go that held **100,000 live WebSocket connections in one server process** for
60 seconds, with a live graph of connections, memory and message round trips.

Every player is one WebSocket connection. The server seats players in rooms of 8, tells the room when
someone joins or leaves, answers pings, and passes chat lines to the other 7 players in the room.
The WebSocket code is written on Go's standard library only; the project has no Go dependencies.

The page in [`docs/`](docs) plays back the recorded 100,000-player, one-process run on any static host.

![The graph page playing back the 100,000-player run](docs/graph.png)

## Measured on a laptop: 100,000 in one process

`go run ./cmd/check -n 100000 -server-procs 1 -load-procs 1 -src-count 4 -ping 10s -hold 60s`, run on a
Windows 11 laptop (Intel Core Ultra 9 275HX) in Docker Desktop (Linux 6.18 in WSL 2, Go 1.25.14), the
container limited to **4 CPUs**, with an open-file limit of 300,000 (`--ulimit nofile=300000:300000`) and
the source port range 1024 to 65535. The load generator ran in the same container on the same 4 CPUs, over
the loopback interface. 12 of 12 checks passed. Raw files: [`results/run-laptop-1proc-100000.json`](results/run-laptop-1proc-100000.json)
and [`docs/recording.json`](docs/recording.json) (the same recording as `results/recording-laptop-1proc-100000.json`).

| Run | Players held | Failed | Server memory (RSS) while holding | Round trip p50 / p99 / max |
|---|---|---|---|---|
| 1 server process, laptop | **100,000** for 60 s | 0 | 659 to 684 MB (6.7 to 7.0 KB per player) | 0.84 / 3.13 / 37.75 ms |

- the ramp took 27.6 s; 0 players were dropped; 100,005 goroutines were running;
- the server received 9,981 messages per second and sent 16,215 per second;
- 664,035 pings were sent and 664,035 answered; 516,432 of 516,432 chat lines arrived (one process fills
  every room, so every chat line reaches 7 players);
- the Go heap was 96 to 211 MB while holding.

## Measured on a cloud machine: limited to 20,000 open files

The first numbers came from runs of `cmd/check` on one cloud machine: 4 cores (Intel Xeon, 2.3 GHz),
16 GB of memory, Linux 6.18, Go 1.24.7. **The load generator ran on the same machine** and shared the
same 4 cores, and all traffic went over the loopback interface, not a real network. The raw results are
in [`results/`](results); the recording of the 6-process run is `results/recording-cloud-6proc-100000.json`.

| Run | Players held | Failed | Server memory (RSS) while holding | Round trip p50 / p99 / max |
|---|---|---|---|---|
| 6 server processes sharing port 8080 | **100,000** for 60 s | 0 | 653 to 695 MB (6.7 to 7.1 KB per player) | 3.13 / 9.63 / 25.55 ms |
| 1 server process | 19,800 for 60 s | 0 | 133 to 135 MB (6.9 to 7.0 KB per player) | 1.07 / 2.23 / 8.32 ms |
| 1 server process, 21,000 asked | 19,990 | 1,010 timed out | 131 MB | 0.80 / 2.34 / 14.23 ms |

During the 100,000 run:

- the players connected at 4,000 per second; the ramp took 25.6 s;
- each player sent one message every 10 seconds (9 pings and 1 chat line out of 10), so the server
  received 9,965 messages per second and sent 16,174 per second (answers, plus each chat line to 7 others);
- 656,138 pings were sent and 656,138 answered; 0 players were dropped; 100,024 goroutines were running;
- 510,109 chat lines arrived, out of at most 510,160: each server process fills its own rooms, so at most
  one room per process is not full and its chat lines reach fewer than 7 players.

Round trip means: the load generator writes the time into a ping, the server sends it back, and the load
generator subtracts. The histogram has buckets 5 percent wide and reports the upper edge of the bucket,
so a true value can be up to 5 percent lower than the number shown.

### Why 6 processes there and not 1

The cloud machine allows a process at most **20,000 open files**, and every connection is one open file. The
limit could not be raised here (the hard limit is set outside the machine, and raising it needs a
privilege this machine does not give). The third row shows what happens at the limit: one process held
19,990 players, 10 fewer than the limit because the process keeps a few files of its own open,
and the other 1,010 timed out.

So the 100,000 run starts 6 copies of the server that listen on the same port with `SO_REUSEPORT`, and
the Linux kernel spreads new connections between them. The run recorded only the total, not each
process's share. The parent process collects the numbers of all 6 for the graph.
The load generator does the same: 6 processes of 16,667 players, each from its own 2 source addresses.

To hold 100,000 in **one** process, the machine needs a higher open-file limit, for example:

```
ulimit -n 200000              # in the shell that starts the server, if the hard limit allows it
LimitNOFILE=200000            # in a systemd unit
* hard nofile 200000          # in /etc/security/limits.conf, then log in again
```

The server raises its own soft limit to the hard limit when it starts. The cloud runs estimated about
0.7 GB for 100,000 in one process; the laptop run above measured 659 to 684 MB.

The load generator also needs enough source ports: one source address gives about 28,000 ports with
Linux's default range (`/proc/sys/net/ipv4/ip_local_port_range`), so it uses several addresses from
127.0.0.0/8 (`-src-count`).

## A memory bug found with a heap profile

The first version accepted players through Go's `net/http` server and took over the connection after the
upgrade. At 100,000 players the servers used **1,659 to 1,704 MB** of RSS, with a Go heap of 1,257 to
1,299 MB. A heap profile with 5,000 connections showed why: 67 percent of the heap was a 4 KB read buffer
and a 4 KB write buffer that `net/http` keeps for every connection, even after it hands the connection
over. The server now reads the upgrade request itself with a 1 KB buffer that it drops after the
handshake (`ws.ServerHandshake`). Same machine, same load:

| | Before (`net/http`) | After (own handshake) |
|---|---|---|
| Server RSS, 100,000 players | 1,659 to 1,704 MB | 653 to 695 MB |
| Go heap, 100,000 players | 1,257 to 1,299 MB | 150 to 192 MB |
| Server RSS, 19,800 players in 1 process | 334 to 335 MB | 133 to 135 MB |

The before runs are kept in `results/before-nethttp-*.json`.

## Run it

```
go run ./cmd/lobby                  # players on :8080, live graph on http://localhost:8081/
go run ./cmd/loadgen -n 5000        # 5,000 players for 30 seconds; watch the graph
```

On Linux, more processes on one port and more load:

```
go run ./cmd/lobby -procs 6
go run ./cmd/loadgen -n 100000 -procs 6 -src-count 12 -hold 60s
```

The graph page also has a **Join the lobby** button that seats the browser tab as one more player, shows
its room, its own round trip, and lets it chat with the room.

`-procs` above 1 needs Linux. On other systems run one process.

## Protocol

Text frames, one message each:

| Direction | Message | Meaning |
|---|---|---|
| server to player | `w <player> <room>` | welcome, sent once |
| server to player | `j <player>` / `l <player>` | someone joined or left your room |
| player to server | `p <anything>` | ping; the server answers `o <anything>` |
| player to server | `c <text>` | chat; the other players in the room get `m <player> <text>` |

A player that sends nothing for 90 seconds is closed. A player that does not read for 5 seconds while the
server writes to it is closed and counted as a slow drop (0 in every run above).

## Checks and tests

- `go test -race ./...`: 20 tests. The WebSocket code against the RFC 6455 example key, frame sizes 0 to
  4,096 bytes, ping and pong, refused unmasked, oversized and fragmented frames; rooms of 8, chat reaching
  exactly the other 7 in the room, a free seat being reused, empty rooms removed, 1,000 players at once,
  the full-server limit; the graph's sampling, the histogram, and that `docs/index.html` is the served page.
- `go run ./cmd/check`: builds both programs, runs 4,000 players for 10 seconds and checks 12 things,
  among them: all connected, every ping answered, every chat line delivered to 7 players, the graph's
  peak and latency counts equal to what the players measured, and 0 connections after they leave.
  `go run ./cmd/check -n 6000 -server-procs 3 -load-procs 2 -src-count 2` does the same through 3
  processes. The table above came from the same program with larger numbers, for example
  `go run ./cmd/check -n 100000 -server-procs 6 -load-procs 6 -src-count 12 -ping 10s -hold 60s`.
- `node tools/page-check/check.mjs <lobby binary>`: runs the graph page's own script in jsdom, 20 checks,
  once on the recording with no server and once against a running server, where it presses Join, is
  seated, chats and leaves. jsdom runs the script but draws no pixels.
- `python tools/see_it_run.py` (Docker, Playwright and Chrome): the vet, race tests and both checks above
  in `golang:1.25-bookworm`, then the page in real Chrome: the recording's tiles, pixels read back from all
  four charts, and the live page served by the lobby in Docker, where Join seats the Chrome tab as a player
  (its round trip shown), a chat line is sent and Leave brings the server back to 0 connections. 14 of 14
  passed on 2026-12-11. `--full` adds the 100,000-player, one-process run (about 2.5 minutes).

## Layout

```
cmd/lobby       the server and the graph; -procs starts processes that share the port
cmd/loadgen     the load generator; -procs splits the players over processes
cmd/check       runs both and checks the results; writes results/ and docs/recording.json
internal/ws     WebSocket handshake and frames on the standard library
internal/lobby  rooms, counters, the graph's history and data endpoints
internal/hist   lock-free latency histogram
internal/web    the graph page (the same file as docs/index.html)
docs/           the page and the recording of the 100,000, one-process run, for a static host
tools/page-check  the jsdom check of the page
```

## License

MIT
