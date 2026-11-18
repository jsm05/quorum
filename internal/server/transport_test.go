package server

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/raft"
)

// inbox collects delivered messages.
type inbox struct {
	mu   sync.Mutex
	msgs []raft.Message
}

func (b *inbox) deliver(m raft.Message) {
	b.mu.Lock()
	b.msgs = append(b.msgs, m)
	b.mu.Unlock()
}

func (b *inbox) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.msgs)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func newPair(t *testing.T) (a, b *Transport, inA, inB *inbox, addrs map[raft.ID]string) {
	addrs = map[raft.ID]string{1: freeAddr(t), 2: freeAddr(t)}
	inA, inB = &inbox{}, &inbox{}
	var err error
	if a, err = NewTransport(TransportConfig{ID: 1, Addrs: addrs, Deliver: inA.deliver}); err != nil {
		t.Fatal(err)
	}
	if b, err = NewTransport(TransportConfig{ID: 2, Addrs: addrs, Deliver: inB.deliver}); err != nil {
		t.Fatal(err)
	}
	return a, b, inA, inB, addrs
}

// T11.2: messages flow both ways, and after the peer restarts the sender
// reconnects on its own.
func TestTransportReconnects(t *testing.T) {
	a, b, _, inB, addrs := newPair(t)
	defer a.Close()
	a.Send(raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 1})
	waitFor(t, "first message", func() bool { return inB.count() == 1 })

	b.Close() // the peer goes away...
	inB2 := &inbox{}
	b2, err := NewTransport(TransportConfig{ID: 2, Addrs: addrs, Deliver: inB2.deliver})
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close()
	// ...and comes back. Messages sent while the connection is broken may
	// be lost (Raft resends); keep sending until one arrives.
	waitFor(t, "a message after the restart", func() bool {
		a.Send(raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 2})
		time.Sleep(10 * time.Millisecond)
		return inB2.count() > 0
	})
}

// T11.2: a full queue drops instead of blocking, and counts what it dropped.
func TestTransportDropsWhenFull(t *testing.T) {
	addrs := map[raft.ID]string{1: freeAddr(t), 2: freeAddr(t)} // nobody listens on 2
	a, err := NewTransport(TransportConfig{ID: 1, Addrs: addrs, Deliver: func(raft.Message) {}, QueueSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	start := time.Now()
	for i := 0; i < 1000; i++ {
		a.Send(raft.Message{Type: raft.MsgApp, From: 1, To: 2})
	}
	if time.Since(start) > time.Second {
		t.Fatal("Send blocked")
	}
	if d := a.Stats().Dropped; d < 1000-8-1 {
		t.Fatalf("dropped %d of 1000 with a queue of 8", d)
	}
	a.Send(raft.Message{Type: raft.MsgApp, From: 1, To: 9}) // unknown peer: dropped, no panic
}

// T11.2: an oversized frame closes the connection and is counted; the
// receiver keeps serving other connections.
func TestTransportRejectsOversizedFrames(t *testing.T) {
	addrs := map[raft.ID]string{1: freeAddr(t), 2: freeAddr(t)}
	in := &inbox{}
	b, err := NewTransport(TransportConfig{ID: 2, Addrs: addrs, Deliver: in.deliver, MaxFrame: 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	conn, err := net.Dial("tcp", addrs[2])
	if err != nil {
		t.Fatal(err)
	}
	writeFrame(conn, make([]byte, 4096))
	buf := make([]byte, 1)
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("connection still open after an oversized frame")
	}
	conn.Close()
	if b.Stats().BadFrames != 1 {
		t.Fatalf("bad frames %d, want 1", b.Stats().BadFrames)
	}
	// Garbage that frames correctly but does not decode is also refused.
	conn2, _ := net.Dial("tcp", addrs[2])
	writeFrame(conn2, []byte{99, 1, 2})
	waitFor(t, "garbage counted", func() bool { return b.Stats().BadFrames == 2 })
	conn2.Close()
	// A proper sender still gets through.
	a, err := NewTransport(TransportConfig{ID: 1, Addrs: addrs, Deliver: func(raft.Message) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	a.Send(raft.Message{Type: raft.MsgVote, From: 1, To: 2})
	waitFor(t, "valid message", func() bool { return in.count() == 1 })
}
