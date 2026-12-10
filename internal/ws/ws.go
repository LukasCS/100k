// Package ws is a small WebSocket (RFC 6455) implementation that covers what the
// lobby needs: text frames, ping, pong and close, single frames up to MaxPayload.
// It is written on the standard library only, so that the memory each connection
// costs is known and small: no buffered reader or writer is kept per connection.
package ws

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Opcodes used by the lobby.
const (
	OpText  = 0x1
	OpClose = 0x8
	OpPing  = 0x9
	OpPong  = 0xA
)

// MaxPayload is the largest frame payload accepted. Lobby messages are short.
const MaxPayload = 4096

const magicGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

var (
	ErrTooLarge   = errors.New("ws: frame larger than MaxPayload")
	ErrFragmented = errors.New("ws: fragmented frames are not supported")
	ErrMask       = errors.New("ws: wrong masking for this side")
)

// Conn is one WebSocket connection. Reads must come from one goroutine.
// Writes may come from any goroutine; they are serialised by a mutex.
type Conn struct {
	nc      net.Conn
	r       io.Reader // nc, or a bufio.Reader only while it still holds bytes
	client  bool      // a client masks what it sends and expects unmasked frames
	wmu     sync.Mutex
	hdr     [14]byte
	WriteTO time.Duration
}

// NetConn returns the underlying connection.
func (c *Conn) NetConn() net.Conn { return c.nc }

// Close closes the underlying connection.
func (c *Conn) Close() error { return c.nc.Close() }

// AcceptKey computes the Sec-WebSocket-Accept value for a client key.
func AcceptKey(key string) string {
	h := sha1.New()
	h.Write([]byte(key + magicGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// Upgrade turns an HTTP request into a server-side WebSocket connection.
func Upgrade(w http.ResponseWriter, r *http.Request) (*Conn, error) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") ||
		!headerHas(r.Header.Get("Connection"), "upgrade") {
		http.Error(w, "expected a WebSocket upgrade", http.StatusBadRequest)
		return nil, errors.New("ws: not an upgrade request")
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" || r.Header.Get("Sec-WebSocket-Version") != "13" {
		http.Error(w, "bad WebSocket handshake", http.StatusBadRequest)
		return nil, errors.New("ws: bad handshake")
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		return nil, errors.New("ws: response cannot be hijacked")
	}
	nc, brw, err := hj.Hijack()
	if err != nil {
		return nil, err
	}
	resp := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
		AcceptKey(key) + "\r\n\r\n"
	if _, err := nc.Write([]byte(resp)); err != nil {
		nc.Close()
		return nil, err
	}
	c := &Conn{nc: nc, r: nc, WriteTO: 5 * time.Second}
	// The HTTP server's 4 KB reader is dropped unless the client already sent
	// bytes after the handshake, so an idle connection does not keep it.
	if brw.Reader.Buffered() > 0 {
		c.r = io.MultiReader(io.LimitReader(brw.Reader, int64(brw.Reader.Buffered())), nc)
	}
	return c, nil
}

// ErrBadHandshake is returned by ServerHandshake for a request that is not a
// WebSocket upgrade; a 400 answer has already been written.
var ErrBadHandshake = errors.New("ws: not a WebSocket upgrade request")

// ServerHandshake reads the HTTP upgrade request straight from a fresh
// connection and answers it, without net/http. net/http keeps a 4 KB reader and
// a 4 KB writer for every connection it hands over, which is most of the memory
// an idle player costs; here the 1 KB reader is dropped as soon as the handshake
// is done. If full is not nil and returns true, the player is refused with 503.
func ServerHandshake(nc net.Conn, timeout time.Duration, full func() bool) (*Conn, error) {
	nc.SetDeadline(time.Now().Add(timeout))
	br := bufio.NewReaderSize(nc, 1024)
	req, err := http.ReadRequest(br)
	if err != nil {
		return nil, err
	}
	key := req.Header.Get("Sec-WebSocket-Key")
	if req.Method != http.MethodGet || !strings.EqualFold(req.Header.Get("Upgrade"), "websocket") ||
		!headerHas(req.Header.Get("Connection"), "upgrade") || key == "" ||
		req.Header.Get("Sec-WebSocket-Version") != "13" {
		nc.Write([]byte("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
		return nil, ErrBadHandshake
	}
	if full != nil && full() {
		nc.Write([]byte("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
		return nil, ErrFull
	}
	resp := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
		AcceptKey(key) + "\r\n\r\n"
	if _, err := nc.Write([]byte(resp)); err != nil {
		return nil, err
	}
	nc.SetDeadline(time.Time{})
	c := &Conn{nc: nc, r: nc, WriteTO: 5 * time.Second}
	if br.Buffered() > 0 {
		c.r = io.MultiReader(io.LimitReader(br, int64(br.Buffered())), nc)
	}
	return c, nil
}

// ErrFull is returned by ServerHandshake when the player was refused because the server is full.
var ErrFull = errors.New("ws: server full")

func headerHas(v, token string) bool {
	for _, p := range strings.Split(v, ",") {
		if strings.EqualFold(strings.TrimSpace(p), token) {
			return true
		}
	}
	return false
}

// Dialer opens client connections.
type Dialer struct {
	NetDialer net.Dialer
	Timeout   time.Duration
}

// Dial connects to a ws:// URL such as ws://127.0.0.1:8080/ws?x=1.
func (d *Dialer) Dial(url string) (*Conn, error) {
	if !strings.HasPrefix(url, "ws://") {
		return nil, fmt.Errorf("ws: only ws:// is supported, got %q", url)
	}
	rest := url[len("ws://"):]
	host, path := rest, "/"
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		host, path = rest[:i], rest[i:]
	}
	to := d.Timeout
	if to == 0 {
		to = 10 * time.Second
	}
	nd := d.NetDialer
	nd.Timeout = to
	nc, err := nd.Dial("tcp", host)
	if err != nil {
		return nil, err
	}
	var kb [16]byte
	rand.Read(kb[:])
	key := base64.StdEncoding.EncodeToString(kb[:])
	req := "GET " + path + " HTTP/1.1\r\nHost: " + host + "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\nSec-WebSocket-Version: 13\r\n\r\n"
	nc.SetDeadline(time.Now().Add(to))
	if _, err := nc.Write([]byte(req)); err != nil {
		nc.Close()
		return nil, err
	}
	br := bufio.NewReaderSize(nc, 256)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		nc.Close()
		return nil, err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("Sec-WebSocket-Accept") != AcceptKey(key) {
		nc.Close()
		return nil, fmt.Errorf("ws: handshake refused: %s", resp.Status)
	}
	nc.SetDeadline(time.Time{})
	c := &Conn{nc: nc, r: nc, client: true, WriteTO: 5 * time.Second}
	if br.Buffered() > 0 {
		c.r = io.MultiReader(io.LimitReader(br, int64(br.Buffered())), nc)
	}
	return c, nil
}

// WriteFrame sends one complete frame. Safe for concurrent use.
func (c *Conn) WriteFrame(op byte, payload []byte) error {
	if len(payload) > MaxPayload {
		return ErrTooLarge
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	h := c.hdr[:0]
	h = append(h, 0x80|op)
	var maskBit byte
	if c.client {
		maskBit = 0x80
	}
	n := len(payload)
	switch {
	case n < 126:
		h = append(h, maskBit|byte(n))
	default:
		h = append(h, maskBit|126, byte(n>>8), byte(n))
	}
	buf := make([]byte, 0, len(h)+4+n)
	buf = append(buf, h...)
	if c.client {
		var m [4]byte
		rand.Read(m[:])
		buf = append(buf, m[:]...)
		start := len(buf)
		buf = append(buf, payload...)
		for i := range payload {
			buf[start+i] ^= m[i&3]
		}
	} else {
		buf = append(buf, payload...)
	}
	if c.WriteTO > 0 {
		c.nc.SetWriteDeadline(time.Now().Add(c.WriteTO))
	}
	_, err := c.nc.Write(buf)
	return err
}

// WriteText sends a text frame.
func (c *Conn) WriteText(s string) error { return c.WriteFrame(OpText, []byte(s)) }

// ReadFrame reads the next frame. Ping is answered with pong automatically and
// not returned. A close frame is answered and returned as io.EOF.
func (c *Conn) ReadFrame() (op byte, payload []byte, err error) {
	for {
		var h [2]byte
		if _, err = io.ReadFull(c.r, h[:]); err != nil {
			return 0, nil, err
		}
		fin := h[0]&0x80 != 0
		op = h[0] & 0x0F
		masked := h[1]&0x80 != 0
		n := int(h[1] & 0x7F)
		if !fin || op == 0 {
			return 0, nil, ErrFragmented
		}
		if masked == c.client { // the server receives masked frames, the client unmasked ones
			return 0, nil, ErrMask
		}
		switch n {
		case 126:
			var ext [2]byte
			if _, err = io.ReadFull(c.r, ext[:]); err != nil {
				return 0, nil, err
			}
			n = int(binary.BigEndian.Uint16(ext[:]))
		case 127:
			return 0, nil, ErrTooLarge
		}
		if n > MaxPayload {
			return 0, nil, ErrTooLarge
		}
		var m [4]byte
		if masked {
			if _, err = io.ReadFull(c.r, m[:]); err != nil {
				return 0, nil, err
			}
		}
		payload = make([]byte, n)
		if _, err = io.ReadFull(c.r, payload); err != nil {
			return 0, nil, err
		}
		if masked {
			for i := range payload {
				payload[i] ^= m[i&3]
			}
		}
		switch op {
		case OpPing:
			if err = c.WriteFrame(OpPong, payload); err != nil {
				return 0, nil, err
			}
			continue
		case OpPong:
			continue
		case OpClose:
			c.WriteFrame(OpClose, nil)
			return OpClose, nil, io.EOF
		}
		return op, payload, nil
	}
}
