package server

import (
	"bufio"
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jsm05/quorum/internal/raft"
)

// TransportConfig sets up the peer network of one node.
type TransportConfig struct {
	ID        raft.ID
	Addrs     map[raft.ID]string // every member's peer address, this node's included
	Deliver   func(raft.Message) // called from reader goroutines; must not block for long
	QueueSize int                // per-peer send queue [1024]
	MaxFrame  int                // largest frame accepted [64 MiB]
	Logger    *slog.Logger
	// Delay holds every outgoing message this long before writing it
	// (EVAL 5.1 config D: 0.5 ms each way). Messages keep their order and
	// are pipelined, so it adds latency without capping throughput.
	Delay time.Duration
}

// TransportStats counts what the transport did.
type TransportStats struct {
	Sent, Received, Dropped, BadFrames, Dials int64
	SentBytes                                 int64
}

// Transport carries Raft messages over TCP. Each peer has one outbound
// connection fed by a bounded queue and one writer goroutine; a full queue
// drops the message (Raft resends what matters: heartbeats repeat, and
// AppendEntries is retried from the follower's match). Inbound connections
// get a reader goroutine each. Nothing here ever blocks the event loop.
type Transport struct {
	cfg    TransportConfig
	ln     net.Listener
	peers  map[raft.ID]*peer
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu      sync.Mutex
	inbound map[net.Conn]struct{}

	sent, received, dropped, badFrames, dials atomic.Int64
	sentBytes                                 atomic.Int64 // frame payload bytes written to peers
}

type peer struct {
	id   raft.ID
	addr string
	q    chan queued
}

type queued struct {
	m  raft.Message
	at time.Time // when Send was called (only set with a Delay)
}

// NewTransport listens on this node's address and starts a writer for
// every peer.
func NewTransport(cfg TransportConfig) (*Transport, error) {
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 1024
	}
	if cfg.MaxFrame <= 0 {
		cfg.MaxFrame = 64 << 20
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	ln, err := net.Listen("tcp", cfg.Addrs[cfg.ID])
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{cfg: cfg, ln: ln, peers: map[raft.ID]*peer{}, ctx: ctx, cancel: cancel, inbound: map[net.Conn]struct{}{}}
	for id, addr := range cfg.Addrs {
		if id == cfg.ID {
			continue
		}
		p := &peer{id: id, addr: addr, q: make(chan queued, cfg.QueueSize)}
		t.peers[id] = p
		t.wg.Add(1)
		go t.writer(p)
	}
	t.wg.Add(1)
	go t.accept()
	return t, nil
}

// Send queues m for its destination, or drops it if the queue is full or
// the destination is unknown. It never blocks.
func (t *Transport) Send(m raft.Message) {
	p := t.peers[m.To]
	if p == nil {
		t.dropped.Add(1)
		return
	}
	q := queued{m: m}
	if t.cfg.Delay > 0 {
		q.at = time.Now()
	}
	select {
	case p.q <- q:
	default:
		t.dropped.Add(1)
	}
}

// Stats returns the counters.
func (t *Transport) Stats() TransportStats {
	return TransportStats{Sent: t.sent.Load(), Received: t.received.Load(), Dropped: t.dropped.Load(),
		BadFrames: t.badFrames.Load(), Dials: t.dials.Load(), SentBytes: t.sentBytes.Load()}
}

// writer keeps one connection to p open and writes queued messages to it.
// On any error it drops the connection (and the message being written)
// and dials again with backoff.
func (t *Transport) writer(p *peer) {
	defer t.wg.Done()
	backoff := 10 * time.Millisecond
	for {
		d := net.Dialer{Timeout: time.Second}
		conn, err := d.DialContext(t.ctx, "tcp", p.addr)
		t.dials.Add(1)
		if err != nil {
			select {
			case <-t.ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, 500*time.Millisecond)
			continue
		}
		backoff = 10 * time.Millisecond
		t.pump(p, conn)
		conn.Close()
		if t.ctx.Err() != nil {
			return
		}
	}
}

// pump writes messages from p's queue to conn until an error or Close.
// It flushes whenever the queue is momentarily empty, so a burst of
// messages shares one write.
func (t *Transport) pump(p *peer, conn net.Conn) {
	w := bufio.NewWriterSize(conn, 64<<10)
	// Close the connection when the transport closes, to unblock a write.
	stop := context.AfterFunc(t.ctx, func() { conn.Close() })
	defer stop()
	for {
		var q queued
		select {
		case <-t.ctx.Done():
			return
		case q = <-p.q:
		}
		if t.cfg.Delay > 0 {
			if wait := time.Until(q.at.Add(t.cfg.Delay)); wait > 0 {
				if err := w.Flush(); err != nil { // do not hold earlier messages back
					return
				}
				time.Sleep(wait)
			}
		}
		conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
		frame := EncodeMessage(q.m)
		if err := writeFrame(w, frame); err != nil {
			return
		}
		t.sent.Add(1)
		t.sentBytes.Add(int64(len(frame)))
		if len(p.q) == 0 {
			if err := w.Flush(); err != nil {
				return
			}
		}
	}
}

func (t *Transport) accept() {
	defer t.wg.Done()
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			return // listener closed
		}
		t.mu.Lock()
		if t.ctx.Err() != nil {
			t.mu.Unlock()
			conn.Close()
			return
		}
		t.inbound[conn] = struct{}{}
		t.mu.Unlock()
		t.wg.Add(1)
		go t.read(conn)
	}
}

// read decodes frames from one inbound connection. A frame that is too
// large or does not decode ends the connection: the peer is broken or not
// a peer, and its sender will reconnect.
func (t *Transport) read(conn net.Conn) {
	defer t.wg.Done()
	defer func() {
		t.mu.Lock()
		delete(t.inbound, conn)
		t.mu.Unlock()
		conn.Close()
	}()
	r := bufio.NewReaderSize(conn, 64<<10)
	for {
		b, err := readFrame(r, t.cfg.MaxFrame)
		if errors.Is(err, ErrFrameTooLarge) {
			t.badFrames.Add(1)
			t.cfg.Logger.Warn("peer frame too large", "remote", conn.RemoteAddr(), "err", err)
			return
		}
		if err != nil {
			return
		}
		m, err := DecodeMessage(b)
		if err != nil {
			t.badFrames.Add(1)
			t.cfg.Logger.Warn("bad peer message", "remote", conn.RemoteAddr(), "err", err)
			return
		}
		t.received.Add(1)
		t.cfg.Deliver(m)
	}
}

// Close stops every goroutine and closes every connection.
func (t *Transport) Close() error {
	t.mu.Lock()
	t.cancel()
	err := t.ln.Close()
	for c := range t.inbound {
		c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
	return err
}
