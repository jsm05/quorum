// Package server is the shell around the deterministic core: one event
// loop goroutine that owns the node, a ticker, the TCP transport and the
// HTTP API. Everything that touches Raft, the WAL or the state machine runs
// on the loop goroutine, so the core needs no locks (DESIGN 7.1, 8.5).
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/node"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/vfs"
)

// Config sets up one server. Zero values mean the defaults in brackets.
type Config struct {
	ID      raft.ID
	Peers   map[raft.ID]string // peer (Raft) addresses of every member
	APIs    map[raft.ID]string // HTTP addresses of every member, for leader hints
	DataDir string
	Node    node.Config // tuning; ID and Peers are filled in

	QueueSize      int           // client requests waiting for the loop [4096]
	RequestTimeout time.Duration // how long a request waits for its result [5s]
	// MaxQueueWait: a request that waited longer than this for the loop is
	// answered 503 without being proposed [1s, the client's attempt timeout:
	// by then the client has retried; negative: never]. M16.
	MaxQueueWait time.Duration
	// NoPeerBatch turns off batching of peer messages and timers on the
	// loop (ablation of M16; client requests are still batched).
	NoPeerBatch bool
	Logger      *slog.Logger

	// MaxBatch caps how many queued requests share one loop turn, and so
	// one fsync [256]. 1 turns group commit off (ablation A1).
	MaxBatch int
	// PeerDelay is added to every outgoing peer message (EVAL config D).
	PeerDelay time.Duration
	// FsyncDelay is added to every fsync, to stand in for a slow disk in
	// benchmarks (M16: the laptop's 1.8 ms). Never set in production.
	FsyncDelay time.Duration
}

// Server is one running member.
type Server struct {
	cfg    Config
	log    *slog.Logger
	node   *node.Node
	tr     *Transport
	http   *http.Server
	ln     net.Listener
	events chan func()   // ticks, timers, peer messages, internal calls
	reqs   chan *request // client requests (the proposal queue)
	ctx    context.Context
	cancel context.CancelFunc
	loopWG sync.WaitGroup
	httpWG sync.WaitGroup
	m      *metrics

	closeOnce sync.Once
	closeErr  error

	lastRole  raft.Role // loop goroutine only
	lastTerm  uint64
	noopIndex uint64
}

// env is what the node sees of the world (node.Env).
type env struct {
	s   *Server
	fs  vfs.FS
	rng *rand.Rand
}

func (e *env) Send(to raft.ID, m raft.Message) {
	if e.s.tr != nil {
		e.s.tr.Send(m)
	}
}
func (e *env) FS() vfs.FS       { return e.fs }
func (e *env) Rand() *rand.Rand { return e.rng }
func (e *env) Logf(f string, a ...any) {
	e.s.log.Info(fmt.Sprintf(f, a...))
}

// After runs fn on the loop goroutine after d. A timer that fires after
// Close is dropped.
func (e *env) After(d time.Duration, fn func()) {
	time.AfterFunc(d, func() { e.s.post(fn) })
}

// post hands fn to the loop, waiting for room. Ticks and timers must not
// be lost: the node reschedules its next tick from inside the current one.
func (s *Server) post(fn func()) {
	select {
	case s.events <- fn:
	case <-s.ctx.Done():
	}
}

// Start opens the node from DataDir, starts the transport, the loop and
// the HTTP listener.
func Start(cfg Config) (*Server, error) {
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 4096
	}
	if cfg.MaxQueueWait == 0 {
		cfg.MaxQueueWait = time.Second
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 256
	}
	log := cfg.Logger.With("node", int(cfg.ID))
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{cfg: cfg, log: log, events: make(chan func(), 4096), reqs: make(chan *request, cfg.QueueSize),
		ctx: ctx, cancel: cancel, m: newMetrics()}

	nc := cfg.Node
	nc.ID = cfg.ID
	nc.Peers = nil
	for id := range cfg.Peers {
		nc.Peers = append(nc.Peers, id)
	}
	e := &env{s: s, fs: &timedFS{FS: vfs.NewOSFS(cfg.DataDir), h: s.m.fsync, delay: cfg.FsyncDelay}, rng: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(cfg.ID)))}
	n, err := node.Start(nc, e, nil)
	if err != nil {
		cancel()
		return nil, err
	}
	s.node = n

	tr, err := NewTransport(TransportConfig{ID: cfg.ID, Addrs: cfg.Peers, Logger: log, Delay: cfg.PeerDelay, Deliver: func(m raft.Message) {
		// Never block a reader: if the loop is this far behind, drop the
		// message and let Raft resend.
		select {
		case s.events <- func() { s.node.Receive(m) }:
		default:
			s.m.loopDrops.Add(1)
		}
	}})
	if err != nil {
		cancel()
		n.Close()
		return nil, err
	}
	s.tr = tr

	ln, err := net.Listen("tcp", cfg.APIs[cfg.ID])
	if err != nil {
		cancel()
		tr.Close()
		n.Close()
		return nil, err
	}
	s.ln = ln
	s.http = &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}

	s.loopWG.Add(1)
	go s.loop()
	s.httpWG.Add(1)
	go func() {
		defer s.httpWG.Done()
		if err := s.http.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
		}
	}()
	log.Info("started", "api", ln.Addr().String(), "peers", cfg.Peers[cfg.ID])
	return s, nil
}

// loop is the only goroutine that touches the node.
//
// Group commit happens here: after taking one client request, the loop
// takes every other request already queued (up to 256) inside one
// node.Batch, so they share a single WAL write and fsync. Requests queue
// up exactly while the previous fsync runs, so the batch grows with load.
func (s *Server) loop() {
	defer s.loopWG.Done()
	for {
		var turn time.Time
		var before loopCounters
		items := 1
		select {
		case <-s.ctx.Done():
			return
		case fn := <-s.events:
			turn, before = time.Now(), s.loopCounters()
			if s.cfg.NoPeerBatch {
				fn()
			} else {
				s.node.Batch(func() { fn(); items += s.takeQueued() })
			}
		case r := <-s.reqs:
			turn, before = time.Now(), s.loopCounters()
			s.node.Batch(func() { s.handle(r); items += s.takeQueued() })
		}
		d := time.Since(turn)
		s.m.loopTurn.observe(d.Seconds())
		if d > slowTurn {
			s.slowTurn(d, items, before)
		}
		s.watchRole()
	}
}

// slowTurn is the loop turn length worth a log line: about a third of the
// shortest election timeout, so a stall that could cost an election shows.
const slowTurn = 100 * time.Millisecond

// loopCounters is what a turn did, read before and after it.
type loopCounters struct {
	flushes, compactions int
	snapIndex            uint64
}

func (s *Server) loopCounters() loopCounters {
	c := loopCounters{snapIndex: s.node.SnapIndex()}
	if e, ok := s.node.SM().(interface{ EngineMetrics() lsm.Metrics }); ok {
		m := e.EngineMetrics()
		c.flushes, c.compactions = m.Flushes, m.Compactions
	}
	return c
}

// slowTurn logs a long loop turn with what happened in it.
func (s *Server) slowTurn(d time.Duration, items int, before loopCounters) {
	after := s.loopCounters()
	s.m.slowTurns.Add(1)
	s.log.Warn("slow loop turn", "ms", d.Milliseconds(), "items", items,
		"flushes", after.flushes-before.flushes, "compactions", after.compactions-before.compactions,
		"checkpoint", after.snapIndex != before.snapIndex, "role", s.node.Status().Role.String())
}

// takeQueued handles whatever else is already waiting, peer messages and
// timers as well as client requests, up to MaxBatch, inside the caller's
// node.Batch: everything shares one WAL write and one fsync, and replies go
// out after it. Before M16 only client requests were batched, so a follower
// paid one fsync per AppendEntries, and after a single slow fsync it stayed
// behind for as long as the stall had lasted.
func (s *Server) takeQueued() int {
	events := s.events
	if s.cfg.NoPeerBatch {
		events = nil // a nil channel is never ready
	}
	n := 0
	for ; n+1 < s.cfg.MaxBatch; n++ {
		select {
		case fn := <-events:
			fn()
		case r := <-s.reqs:
			s.handle(r)
		default:
			return n
		}
	}
	return n
}

// watchRole logs role changes and the moment a new leader's first entry
// (its no-op) commits. The failover benchmark reads these lines (EVAL 6).
func (s *Server) watchRole() {
	st := s.node.Status()
	if st.Role != s.lastRole || st.Term != s.lastTerm {
		s.log.Info("role", "role", st.Role.String(), "term", st.Term, "leader", int(st.Lead))
		if st.Role == raft.Leader && s.lastRole != raft.Leader {
			s.noopIndex = st.LastIndex // the no-op appended on election
		}
		s.lastRole, s.lastTerm = st.Role, st.Term
	}
	if s.noopIndex > 0 && st.Role == raft.Leader && st.Commit >= s.noopIndex {
		s.log.Info("leader committed its first entry", "term", st.Term, "index", s.noopIndex)
		s.noopIndex = 0
	}
}

// call runs fn on the loop and waits for it.
func (s *Server) call(fn func()) error {
	done := make(chan struct{})
	select {
	case s.events <- func() { fn(); close(done) }:
	case <-s.ctx.Done():
		return errClosed
	}
	select {
	case <-done:
		return nil
	case <-s.ctx.Done():
		return errClosed
	}
}

var errClosed = errors.New("server: closed")

// Close shuts down gracefully: stop accepting HTTP requests and let
// in-flight ones finish (up to 5 s), stop the loop, close the transport,
// then close the node's files. It returns when every goroutine has exited.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := s.http.Shutdown(ctx)
		s.httpWG.Wait()
		s.cancel()
		s.loopWG.Wait()
		s.closeErr = errors.Join(err, s.tr.Close(), s.node.Close())
		s.log.Info("stopped")
	})
	return s.closeErr
}

// Kill stops the server abruptly, as close to a crash as one process can
// get without exiting: open HTTP connections are cut mid-request, the loop
// stops wherever it is, nothing is drained. Data on disk is whatever was
// fsynced, which is all the protocol relies on. (Real kill -9 is M12.)
func (s *Server) Kill() {
	s.closeOnce.Do(func() {
		s.http.Close()
		s.cancel()
		s.httpWG.Wait()
		s.loopWG.Wait()
		s.tr.Close()
		s.node.Close()
		s.log.Info("killed")
	})
}

// Addr returns the HTTP address the server listens on.
func (s *Server) Addr() string { return s.ln.Addr().String() }
