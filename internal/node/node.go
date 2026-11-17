package node

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jsm05/quorum/internal/bugs"
	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/vfs"
	"github.com/jsm05/quorum/internal/wal"
)

// Env is everything the driver may use to reach the world.
type Env interface {
	Send(to raft.ID, m raft.Message)
	After(d time.Duration, fn func()) // run fn later; a crash cancels it
	FS() vfs.FS
	Rand() *rand.Rand
	Logf(format string, args ...any)
}

// Observer is told about every applied entry and its result. The simulator
// uses it to check that all nodes apply the same command at each index, and
// that no command takes effect twice.
type Observer interface {
	Applied(id raft.ID, e raft.Entry, r kv.Result)
}

// ErrProposalLost means a different entry was committed at the index a
// proposal was given (a leader change cut it). The client retries.
var ErrProposalLost = errors.New("node: proposal lost to a leader change")

// waiter is a client waiting for its proposal to be applied.
type waiter struct {
	term uint64
	done func(kv.Result, error)
}

// Config sets up a node. Zero values mean the defaults in brackets.
type Config struct {
	ID             raft.ID
	Peers          []raft.ID
	Tick           time.Duration // [10ms]
	ElectionTicks  int           // [30], so timeouts are 300 to 590 ms
	HeartbeatTicks int           // [5], so heartbeats every 50 ms
	DiskLatency    time.Duration // [0] time from writing a Ready to learning it is durable
	Dir            string        // ["raft"]
	WAL            wal.Options
	MaxSessions    int // [kv.DefaultMaxSessions]
}

func (c Config) withDefaults() Config {
	if c.Tick == 0 {
		c.Tick = 10 * time.Millisecond
	}
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 30
	}
	if c.HeartbeatTicks == 0 {
		c.HeartbeatTicks = 5
	}
	if c.Dir == "" {
		c.Dir = "raft"
	}
	return c
}

// Node drives one Raft member.
type Node struct {
	cfg  Config
	env  Env
	obs  Observer
	raft *raft.Raft
	wal  *wal.WAL

	sm      *kv.MemSM
	waiters map[uint64]waiter // by log index

	persisting bool           // a Ready is written and waiting for PersistDone
	dead       bool           // a storage error happened; the node does nothing more
	synced     raft.HardState // last hard state known durable
}

// Start opens the WAL, rebuilds Raft from it and starts the tick loop.
func Start(cfg Config, env Env, obs Observer) (*Node, error) {
	cfg = cfg.withDefaults()
	w, rp, err := wal.Open(env.FS(), cfg.Dir, cfg.WAL)
	if err != nil {
		return nil, fmt.Errorf("node %d: open wal: %w", cfg.ID, err)
	}
	hs, entries, err := rebuild(rp.Records)
	if err != nil {
		return nil, fmt.Errorf("node %d: rebuild: %w", cfg.ID, err)
	}
	n := &Node{
		cfg:     cfg,
		env:     env,
		obs:     obs,
		wal:     w,
		synced:  hs,
		sm:      kv.NewMemSM(cfg.MaxSessions),
		waiters: map[uint64]waiter{},
		raft: raft.New(raft.Config{
			ID:             cfg.ID,
			Peers:          cfg.Peers,
			ElectionTicks:  cfg.ElectionTicks,
			HeartbeatTicks: cfg.HeartbeatTicks,
			PreVote:        true,
			Rand:           env.Rand(),
		}, hs, raft.SnapshotMeta{}, entries),
	}
	env.Logf("start: term %d vote %d, %d entries, %d torn bytes", hs.Term, hs.Vote, len(entries), rp.TornBytes)
	env.After(cfg.Tick, n.onTick)
	n.drain()
	return n, nil
}

func (n *Node) onTick() {
	if n.dead {
		return
	}
	n.raft.Tick()
	n.drain()
	n.env.After(n.cfg.Tick, n.onTick)
}

// Receive handles a message from a peer.
func (n *Node) Receive(m raft.Message) {
	if n.dead {
		return
	}
	n.raft.Step(m)
	n.drain()
}

// Propose asks Raft to append a command. Only the leader accepts. done is
// called once, when the command is applied (with its result) or when a
// different entry is applied at its index (with ErrProposalLost). If the
// node crashes first, done is never called; the client times out.
func (n *Node) Propose(data []byte, done func(kv.Result, error)) error {
	if n.dead {
		return raft.ErrNotLeader
	}
	index, term, err := n.raft.Propose(data)
	if err != nil {
		return err
	}
	if done != nil {
		n.waiters[index] = waiter{term: term, done: done}
	}
	n.drain()
	return nil
}

// drain handles Readys until Raft has none, or one is waiting on the disk.
func (n *Node) drain() {
	for !n.dead && !n.persisting && n.raft.HasReady() {
		rd := n.raft.Ready()
		rd = n.sendEarly(rd)
		if err := n.persist(rd); err != nil {
			n.die(err)
			return
		}
		if n.cfg.DiskLatency > 0 {
			n.persisting = true
			n.env.After(n.cfg.DiskLatency, func() {
				n.persistDone(rd)
				n.drain()
			})
			return
		}
		n.persistDone(rd)
	}
}

// persist writes a Ready's entries, then its hard state, and fsyncs. The
// order matters for torn writes: if the hard state survives, the entries
// before it in the file survived too.
func (n *Node) persist(rd raft.Ready) error {
	var recs []wal.Record
	for _, e := range rd.Entries {
		recs = append(recs, wal.Record{Type: wal.TypeEntry, Data: encodeEntry(e)})
	}
	if rd.HardState != nil {
		recs = append(recs, wal.Record{Type: wal.TypeHardState, Data: encodeHardState(*rd.HardState)})
	}
	if len(recs) == 0 {
		return nil
	}
	if _, err := n.wal.Append(recs...); err != nil {
		return err
	}
	if err := n.wal.Sync(); err != nil {
		return err // never retry an fsync (DESIGN 8.2)
	}
	if rd.HardState != nil {
		n.synced = *rd.HardState
	}
	return nil
}

// persistDone runs once a Ready is durable: send, apply, advance.
func (n *Node) persistDone(rd raft.Ready) {
	n.persisting = false
	if n.dead {
		return
	}
	for _, m := range rd.Messages {
		n.env.Send(m.To, m)
	}
	for _, e := range rd.CommittedEntries {
		n.apply(e)
	}
	n.raft.Advance(rd)
}

// apply runs one committed entry through the state machine and answers
// whoever proposed it here.
func (n *Node) apply(e raft.Entry) {
	var r kv.Result
	if e.Type == raft.EntryNormal {
		r = n.sm.Apply(e.Index, e.Data)
	}
	if n.obs != nil {
		n.obs.Applied(n.cfg.ID, e, r)
	}
	if w, ok := n.waiters[e.Index]; ok {
		delete(n.waiters, e.Index)
		if w.term == e.Term {
			w.done(r, nil)
		} else {
			w.done(kv.Result{}, ErrProposalLost)
		}
	}
}

// sendEarly implements planted bugs B05 and B06: some replies go out before
// the Ready is persisted. In a normal build it returns rd unchanged.
func (n *Node) sendEarly(rd raft.Ready) raft.Ready {
	if !bugs.On(bugs.B05) && !bugs.On(bugs.B06) {
		return rd
	}
	kept := rd.Messages[:0:0]
	for _, m := range rd.Messages {
		early := (bugs.On(bugs.B05) && m.Type == raft.MsgVoteResp && !m.Reject) ||
			(bugs.On(bugs.B06) && m.Type == raft.MsgAppResp && !m.Reject)
		if early {
			n.env.Send(m.To, m)
		} else {
			kept = append(kept, m)
		}
	}
	rd.Messages = kept
	return rd
}

func (n *Node) die(err error) {
	n.dead = true
	n.env.Logf("fatal: %v", err)
}

// Status returns Raft's status.
func (n *Node) Status() raft.Status { return n.raft.Status() }

// Entry returns the log entry at index i.
func (n *Node) Entry(i uint64) (raft.Entry, bool) { return n.raft.Entry(i) }

// SyncedHardState returns the last hard state known to be on disk.
func (n *Node) SyncedHardState() raft.HardState { return n.synced }

// StateHash returns the state machine's hash.
func (n *Node) StateHash() uint64 { return n.sm.Hash() }

// SM returns the state machine, for local reads. A local read is only
// linearizable if the caller has made sure of it (ReadIndex, M6).
func (n *Node) SM() *kv.MemSM { return n.sm }

// Dead reports whether the node stopped after a storage error.
func (n *Node) Dead() bool { return n.dead }
