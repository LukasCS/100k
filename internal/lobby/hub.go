// Package lobby holds players in rooms of RoomSize. One goroutine per player
// reads its messages; writes go straight to the socket under a per-connection lock,
// so a connection costs one goroutine and no buffers while it is idle.
//
// Protocol (text frames):
//
//	server -> client  "w <player> <room>"  welcome, sent once after the join
//	server -> client  "j <player>"         another player joined your room
//	server -> client  "l <player>"         another player left your room
//	client -> server  "p <anything>"       ping; the server answers "o <anything>"
//	client -> server  "c <text>"           chat; the others in the room get "m <player> <text>"
package lobby

import (
	"errors"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LukasCS/100k/internal/ws"
)

// RoomSize is how many players share a room.
const RoomSize = 8

// IdleTimeout closes a connection that sends nothing for this long.
const IdleTimeout = 90 * time.Second

// Player is one connected client.
type Player struct {
	ID   uint64
	conn *ws.Conn
	room *Room
}

// Room is a group of up to RoomSize players.
type Room struct {
	ID      uint64
	mu      sync.Mutex
	members []*Player
}

// Hub assigns players to rooms and counts what happens.
type Hub struct {
	mu       sync.Mutex
	open     []*Room // rooms with a free seat
	nextRoom uint64
	nextID   atomic.Uint64

	Conns      atomic.Int64
	Peak       atomic.Int64
	Rooms      atomic.Int64
	Joins      atomic.Uint64
	Leaves     atomic.Uint64
	MsgsIn     atomic.Uint64
	MsgsOut    atomic.Uint64
	Refused    atomic.Uint64
	AcceptErrs atomic.Uint64 // failed accepts, for example when the process is out of file descriptors
	SlowDrops  atomic.Uint64 // players closed because a write to them took longer than the write timeout
	MaxConns   int64         // 0 means no limit
}

// NewHub returns an empty hub.
func NewHub() *Hub { return &Hub{} }

func (h *Hub) join(p *Player) []*Player {
	h.mu.Lock()
	var r *Room
	if n := len(h.open); n > 0 {
		r = h.open[n-1]
	} else {
		h.nextRoom++
		r = &Room{ID: h.nextRoom, members: make([]*Player, 0, RoomSize)}
		h.open = append(h.open, r)
		h.Rooms.Add(1)
	}
	r.mu.Lock()
	others := append([]*Player(nil), r.members...)
	r.members = append(r.members, p)
	full := len(r.members) == RoomSize
	r.mu.Unlock()
	if full {
		h.open = h.open[:len(h.open)-1]
	}
	h.mu.Unlock()
	p.room = r
	return others
}

func (h *Hub) leave(p *Player) []*Player {
	r := p.room
	h.mu.Lock()
	r.mu.Lock()
	wasFull := len(r.members) == RoomSize
	for i, m := range r.members {
		if m == p {
			last := len(r.members) - 1
			r.members[i] = r.members[last]
			r.members[last] = nil
			r.members = r.members[:last]
			break
		}
	}
	others := append([]*Player(nil), r.members...)
	empty := len(r.members) == 0
	r.mu.Unlock()
	switch {
	case empty:
		// Remove the room from the open list; it is somewhere in it.
		for i, o := range h.open {
			if o == r {
				h.open[i] = h.open[len(h.open)-1]
				h.open[len(h.open)-1] = nil
				h.open = h.open[:len(h.open)-1]
				break
			}
		}
		h.Rooms.Add(-1)
	case wasFull:
		h.open = append(h.open, r)
	}
	h.mu.Unlock()
	return others
}

func (h *Hub) send(to []*Player, msg string) {
	b := []byte(msg)
	for _, o := range to {
		if err := o.conn.WriteFrame(ws.OpText, b); err != nil {
			h.writeFailed(o.conn, err)
			continue
		}
		h.MsgsOut.Add(1)
	}
}

// writeFailed closes a connection whose write failed. A write that timed out
// means the player reads too slowly; anything else means it is already gone.
func (h *Hub) writeFailed(c *ws.Conn, err error) {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		h.SlowDrops.Add(1)
	}
	c.Close() // its own read loop sees the error and leaves
}

// Serve accepts players on ln until it is closed. It does the WebSocket
// handshake itself (see ws.ServerHandshake), so no HTTP server state stays
// attached to a connection.
func (h *Hub) Serve(ln net.Listener) error {
	var backoff time.Duration
	full := func() bool { return h.MaxConns > 0 && h.Conns.Load() >= h.MaxConns }
	for {
		nc, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			// Out of file descriptors or a similar passing error: wait and retry,
			// as net/http does, instead of spinning.
			h.AcceptErrs.Add(1)
			if backoff == 0 {
				backoff = 5 * time.Millisecond
			} else if backoff < time.Second {
				backoff *= 2
			}
			time.Sleep(backoff)
			continue
		}
		backoff = 0
		go func() {
			c, err := ws.ServerHandshake(nc, 10*time.Second, full)
			if err != nil {
				if errors.Is(err, ws.ErrFull) {
					h.Refused.Add(1)
				}
				nc.Close()
				return
			}
			h.Run(c)
		}()
	}
}

// ServeHTTP upgrades the request and runs the player until it disconnects.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.MaxConns > 0 && h.Conns.Load() >= h.MaxConns {
		h.Refused.Add(1)
		http.Error(w, "lobby full", http.StatusServiceUnavailable)
		return
	}
	c, err := ws.Upgrade(w, r)
	if err != nil {
		return
	}
	h.Run(c)
}

// Run serves one upgraded connection until it closes.
func (h *Hub) Run(c *ws.Conn) {
	defer c.Close()
	p := &Player{ID: h.nextID.Add(1), conn: c}
	others := h.join(p)
	// Counted after the seat is taken, so a reader that sees the count also sees the room.
	n := h.Conns.Add(1)
	for {
		pk := h.Peak.Load()
		if n <= pk || h.Peak.CompareAndSwap(pk, n) {
			break
		}
	}
	h.Joins.Add(1)
	id := strconv.FormatUint(p.ID, 10)
	h.send([]*Player{p}, "w "+id+" "+strconv.FormatUint(p.room.ID, 10))
	h.send(others, "j "+id)

	nc := c.NetConn()
	for {
		nc.SetReadDeadline(time.Now().Add(IdleTimeout))
		_, msg, err := c.ReadFrame()
		if err != nil {
			break
		}
		h.MsgsIn.Add(1)
		if len(msg) < 2 || msg[1] != ' ' {
			continue
		}
		switch msg[0] {
		case 'p':
			msg[0] = 'o'
			if err := c.WriteFrame(ws.OpText, msg); err != nil {
				h.writeFailed(c, err)
			} else {
				h.MsgsOut.Add(1)
			}
		case 'c':
			p.room.mu.Lock()
			to := make([]*Player, 0, RoomSize-1)
			for _, m := range p.room.members {
				if m != p {
					to = append(to, m)
				}
			}
			p.room.mu.Unlock()
			h.send(to, "m "+id+" "+string(msg[2:]))
		}
	}
	h.send(h.leave(p), "l "+id)
	h.Conns.Add(-1)
	h.Leaves.Add(1)
}
