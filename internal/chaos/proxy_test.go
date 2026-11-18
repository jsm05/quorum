package chaos

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

// echoServer echoes every byte back.
func echoServer(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { io.Copy(c, c); c.Close() }()
		}
	}()
	return ln.Addr().String()
}

func dial(t *testing.T, l *Link) net.Conn {
	c, err := net.Dial("tcp", l.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// roundTrip sends msg and waits up to wait for it to come back.
func roundTrip(c net.Conn, msg []byte, wait time.Duration) ([]byte, time.Duration, error) {
	start := time.Now()
	if _, err := c.Write(msg); err != nil {
		return nil, 0, err
	}
	c.SetReadDeadline(time.Now().Add(wait))
	buf := make([]byte, len(msg))
	_, err := io.ReadFull(c, buf)
	return buf, time.Since(start), err
}

// T12.1: the proxy passes, blackholes, delays and resets as configured.
func TestLinkModes(t *testing.T) {
	l, err := NewLink(echoServer(t))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	msg := []byte("hello raft")

	c := dial(t, l)
	if got, _, err := roundTrip(c, msg, time.Second); err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("pass: %q %v", got, err)
	}

	// Blackhole: the connection stays open but no byte gets through.
	l.Set(Blackhole, 0)
	if got, _, err := roundTrip(c, msg, 300*time.Millisecond); err == nil {
		t.Fatalf("blackhole passed %q", got)
	}
	if n := l.Stats().Dropped; n < int64(len(msg)) {
		t.Fatalf("blackhole dropped %d bytes, want at least %d", n, len(msg))
	}

	// Delay: bytes arrive, late. A fresh connection, so nothing from the
	// blackholed one is in the way.
	l.Set(Delay, 150*time.Millisecond)
	c2 := dial(t, l)
	got, took, err := roundTrip(c2, msg, 2*time.Second)
	if err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("delay: %q %v", got, err)
	}
	if took < 150*time.Millisecond { // the echo crosses the delayed link both ways: at least one delay
		t.Fatalf("delay: round trip took %v, want at least 150ms", took)
	}

	// Reset: open connections are cut and new ones are closed at once.
	l.Set(Reset, 0)
	c2.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c2.Read(make([]byte, 1)); err == nil {
		t.Fatal("reset: open connection still works")
	}
	c3 := dial(t, l)
	if _, _, err := roundTrip(c3, msg, 300*time.Millisecond); err == nil {
		t.Fatal("reset: a new connection got through")
	}

	// Back to pass: everything works again.
	l.Set(Pass, 0)
	c4 := dial(t, l)
	if got, _, err := roundTrip(c4, msg, time.Second); err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("pass again: %q %v", got, err)
	}
}

// Each link is one direction: blackholing a->b leaves b->a untouched.
func TestLinksAreDirectional(t *testing.T) {
	target := echoServer(t)
	ab, _ := NewLink(target)
	ba, _ := NewLink(target)
	defer ab.Close()
	defer ba.Close()
	ab.Set(Blackhole, 0)
	if _, _, err := roundTrip(dial(t, ab), []byte("x"), 200*time.Millisecond); err == nil {
		t.Fatal("blackholed link passed bytes")
	}
	if got, _, err := roundTrip(dial(t, ba), []byte("y"), time.Second); err != nil || string(got) != "y" {
		t.Fatalf("other direction: %q %v", got, err)
	}
}
