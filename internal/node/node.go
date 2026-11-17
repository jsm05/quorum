package node

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"time"

	"github.com/jsm05/quorum/internal/bugs"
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

// Observer is told about every applied entry. The simulator uses it to
// check that all nodes apply the same command at each index.
type Observer interface {
	Applied(id raft.ID, e raft.Entry)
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

	persisting bool           // a Ready is written and waiting for PersistDone
	dead       bool           // a storage error happened; the node does nothing more
	synced     raft.HardState // last hard state known durable
	stateHash  uint64         // running hash of applied entries (the M4 "state machine")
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
		cfg:    cfg,
		env:    env,
		obs:    obs,
		wal:    w,
		synced: hs,
		raft: raft.New(raft.Config{
			ID:             cfg.ID,
			Peers:          cfg.Peers,
			ElectionTicks:  cfg.ElectionTicks,
			HeartbeatTicks: cfg.HeartbeatTicks,
			PreVote:        true,
			Rand:           env.Rand(),
		}, hs, entries),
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

// Propose asks Raft to append a command. Only the leader accepts.
func (n *Node) Propose(data []byte) error {
	if n.dead {
		return raft.ErrNotLeader
	}
	if err := n.raft.Propose(data); err != nil {
		return err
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

// apply is the M4 state machine: it only folds each entry into a hash, so
// two nodes that applied the same entries in the same order have the same
// hash. The real key-value state machine arrives in M5.
func (n *Node) apply(e raft.Entry) {
	h := fnv.New64a()
	var b [8]byte
	for i := range b {
		b[i] = byte(n.stateHash >> (8 * i))
	}
	h.Write(b[:])
	h.Write(encodeEntry(e))
	n.stateHash = h.Sum64()
	if n.obs != nil {
		n.obs.Applied(n.cfg.ID, e)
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

// StateHash returns the hash of everything applied so far.
func (n *Node) StateHash() uint64 { return n.stateHash }

// Dead reports whether the node stopped after a storage error.
func (n *Node) Dead() bool { return n.dead }
