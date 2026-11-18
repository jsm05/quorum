// Package chaos runs real quorumd processes under faults (M12): a TCP
// fault proxy on every peer link, a nemesis that kills, pauses and
// partitions processes, a workload through the real client library, and
// Porcupine on the history.
package chaos

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Mode is what a link does with the bytes it carries.
type Mode int

const (
	Pass      Mode = iota // forward everything
	Blackhole             // accept and silently drop every byte (the connection stays up)
	Delay                 // forward every chunk after a fixed delay, in order
	Reset                 // cut open connections, and close new ones at once
)

func (m Mode) String() string { return [...]string{"pass", "blackhole", "delay", "reset"}[m] }

// LinkStats counts bytes.
type LinkStats struct{ Forwarded, Dropped int64 }

// Link is a one-way peer link: node i dials the link's address to reach
// node j, so the link carries exactly the i -> j Raft traffic (the
// transport opens one connection per direction). The mode can change at
// any time and applies to connections already open.
type Link struct {
	ln     net.Listener
	target string

	mu    sync.Mutex
	mode  Mode
	delay time.Duration
	conns map[net.Conn]struct{}
	done  bool

	wg                 sync.WaitGroup
	forwarded, dropped atomic.Int64
}

// NewLink listens on a free localhost port and forwards to target.
func NewLink(target string) (*Link, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	l := &Link{ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	l.wg.Add(1)
	go l.accept()
	return l, nil
}

// Addr is where the source node should connect.
func (l *Link) Addr() string { return l.ln.Addr().String() }

// Stats returns the byte counters.
func (l *Link) Stats() LinkStats {
	return LinkStats{Forwarded: l.forwarded.Load(), Dropped: l.dropped.Load()}
}

// Set changes the mode. Reset also cuts every open connection.
func (l *Link) Set(m Mode, delay time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.mode, l.delay = m, delay
	if m == Reset {
		for c := range l.conns {
			c.Close()
		}
	}
}

func (l *Link) state() (Mode, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.mode, l.delay
}

func (l *Link) track(c net.Conn) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done || l.mode == Reset {
		return false
	}
	l.conns[c] = struct{}{}
	return true
}

func (l *Link) untrack(c net.Conn) {
	l.mu.Lock()
	delete(l.conns, c)
	l.mu.Unlock()
	c.Close()
}

func (l *Link) accept() {
	defer l.wg.Done()
	for {
		in, err := l.ln.Accept()
		if err != nil {
			return
		}
		if !l.track(in) {
			in.Close()
			continue
		}
		l.wg.Add(1)
		go l.serve(in)
	}
}

func (l *Link) serve(in net.Conn) {
	defer l.wg.Done()
	defer l.untrack(in)
	out, err := net.DialTimeout("tcp", l.target, time.Second)
	if err != nil {
		return // target down: the source sees its connection close, and redials
	}
	if !l.track(out) {
		out.Close()
		return
	}
	defer l.untrack(out)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); l.pipe(out, in); out.Close(); in.Close() }()
	go func() { defer wg.Done(); l.pipe(in, out); out.Close(); in.Close() }()
	wg.Wait()
}

type chunk struct {
	due time.Time
	b   []byte
}

// pipe copies src to dst under the link's current mode. A reader goroutine
// stamps each chunk; this goroutine writes it once it is due, so delayed
// bytes keep their order and a delay does not slow down reading.
func (l *Link) pipe(dst, src net.Conn) {
	q := make(chan chunk, 1024)
	go func() {
		defer close(q)
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			if n > 0 {
				mode, d := l.state()
				switch mode {
				case Blackhole, Reset:
					l.dropped.Add(int64(n))
				default:
					due := time.Now()
					if mode == Delay {
						due = due.Add(d)
					}
					q <- chunk{due, append([]byte(nil), buf[:n]...)}
				}
			}
			if err != nil {
				return
			}
		}
	}()
	for c := range q {
		if wait := time.Until(c.due); wait > 0 {
			time.Sleep(wait)
		}
		if mode, _ := l.state(); mode == Blackhole || mode == Reset {
			l.dropped.Add(int64(len(c.b))) // the link went down while this was in flight
			continue
		}
		if _, err := dst.Write(c.b); err != nil {
			for range q { // drain so the reader can finish
			}
			return
		}
		l.forwarded.Add(int64(len(c.b)))
	}
}

// Close stops the link and cuts its connections.
func (l *Link) Close() {
	l.mu.Lock()
	l.done = true
	for c := range l.conns {
		c.Close()
	}
	l.mu.Unlock()
	l.ln.Close()
	l.wg.Wait()
}
