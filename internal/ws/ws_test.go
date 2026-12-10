package ws

import (
	"bytes"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAcceptKeyMatchesTheRFCExample(t *testing.T) {
	// RFC 6455 section 1.3 gives this key and answer.
	if got := AcceptKey("dGhlIHNhbXBsZSBub25jZQ=="); got != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		t.Fatalf("got %q", got)
	}
}

func echoServer(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Upgrade(w, r)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			op, p, err := c.ReadFrame()
			if err != nil {
				return
			}
			c.WriteFrame(op, p)
		}
	}))
	t.Cleanup(srv.Close)
	return "ws://" + strings.TrimPrefix(srv.URL, "http://") + "/"
}

func TestTextRoundTripShortAndLong(t *testing.T) {
	c, err := (&Dialer{}).Dial(echoServer(t))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, n := range []int{0, 1, 125, 126, 1000, MaxPayload} {
		msg := bytes.Repeat([]byte("x"), n)
		if err := c.WriteFrame(OpText, msg); err != nil {
			t.Fatal(err)
		}
		op, got, err := c.ReadFrame()
		if err != nil || op != OpText || !bytes.Equal(got, msg) {
			t.Fatalf("length %d: op %d err %v, %d bytes back", n, op, err, len(got))
		}
	}
}

func TestPingIsAnsweredWithPong(t *testing.T) {
	c, err := (&Dialer{}).Dial(echoServer(t))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// Read raw: the client's ReadFrame would swallow the pong.
	if err := c.WriteFrame(OpPing, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	c.nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4)
	if _, err := c.nc.Read(buf); err != nil {
		t.Fatal(err)
	}
	if buf[0] != 0x80|OpPong || buf[1] != 2 || string(buf[2:]) != "hi" {
		t.Fatalf("got % x", buf)
	}
}

func TestServerRejectsUnmaskedAndOversizedFrames(t *testing.T) {
	for name, frame := range map[string][]byte{
		"unmasked":   {0x81, 0x02, 'h', 'i'},
		"oversized":  {0x81, 0x80 | 127, 0, 0, 0, 0, 0, 1, 0, 0, 1, 2, 3, 4},
		"fragmented": {0x01, 0x80 | 1, 1, 2, 3, 4, 'x'},
	} {
		t.Run(name, func(t *testing.T) {
			got := make(chan error, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := Upgrade(w, r)
				if err != nil {
					got <- err
					return
				}
				_, _, err = c.ReadFrame()
				got <- err
				c.Close()
			}))
			defer srv.Close()
			c, err := (&Dialer{}).Dial("ws://" + strings.TrimPrefix(srv.URL, "http://") + "/")
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			c.nc.Write(frame)
			select {
			case err := <-got:
				if err == nil {
					t.Fatal("frame was accepted")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("server did not answer")
			}
		})
	}
}

func TestUpgradeRefusesPlainHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		Upgrade(w, r)
	}))
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestDialRefusesNonWebSocketServer(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		buf := make([]byte, 1024)
		c.Read(buf)
		c.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"))
		c.Close()
	}()
	if _, err := (&Dialer{Timeout: 2 * time.Second}).Dial("ws://" + ln.Addr().String() + "/"); err == nil {
		t.Fatal("dial succeeded against a plain HTTP server")
	}
}
