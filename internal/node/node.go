package node

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/jsm05/quorum/internal/bugs"
	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/lsm"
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
	// Restored is called when the state machine is replaced by a snapshot,
	// with the state's hash right after. installed is true for a snapshot
	// received from the leader, false for one loaded at restart.
	Restored(id raft.ID, index uint64, hash uint64, installed bool)
}

// ErrProposalLost means a different entry was committed at the index a
// proposal was given (a leader change cut it). The client retries.
var ErrProposalLost = errors.New("node: proposal lost to a leader change")

// readWaiter is a client waiting for a linearizable read.
type readWaiter struct {
	key   string
	index uint64 // serve once applied reaches this (set when confirmed)
	ready bool   // a majority confirmed the leader
	done  func(kv.Result, error)
}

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

	// SendBeforeFsync sends the leader's AppendEntries (and snapshot
	// chunks) before its own WAL fsync instead of after (ablation A2,
	// thesis 10.2.1). Safe because the leader counts itself towards a
	// commit only for entries that are durable on it (maybeCommit uses
	// stabled). Replies and votes still wait for the fsync.
	SendBeforeFsync bool

	// LazyCommit skips writing (and fsyncing) a Ready whose only change is
	// a higher commit index. Raft's commit index is volatile (paper Figure
	// 2); Quorum stores it only as a hint for faster replay after a
	// restart, and a stale hint is safe. Found by profiling the leader at
	// M13: it fsynced once per follower acknowledgement just to record the
	// new commit index (optimisation A4).
	LazyCommit bool

	// LazySnapshot gives Raft a snapshot that is serialised only when a
	// follower needs one, instead of at every checkpoint and every start.
	// With an LSM holding 100 MB, serialising froze the loop for about
	// 2 s each time (optimisation A6, found by the loop-turn histogram).
	LazySnapshot bool
	Dir          string // ["raft"]
	WAL          wal.Options
	MaxSessions  int    // [kv.DefaultMaxSessions]
	SnapDir      string // ["snap"] (mem engine)

	// Engine picks the state machine: EngineMem (default) or EngineLSM,
	// which lives in EngineDir ["sm"] with options LSM.
	Engine    string
	EngineDir string
	LSM       lsm.Options

	// SnapshotThreshold: take a snapshot once this many entries have been
	// applied since the last one [10,000]. TrailingEntries are kept in the
	// log after a snapshot so a slightly slow follower can catch up without
	// one [1,000]. SnapshotChunk is the InstallSnapshot chunk size [64 KiB].
	SnapshotThreshold uint64
	TrailingEntries   uint64
	SnapshotChunk     int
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
	if c.SnapDir == "" {
		c.SnapDir = "snap"
	}
	if c.EngineDir == "" {
		c.EngineDir = "sm"
	}
	if c.SnapshotThreshold == 0 {
		c.SnapshotThreshold = 10000
	}
	if c.TrailingEntries == 0 {
		c.TrailingEntries = 1000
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

	sm        StateMachine
	waiters   map[uint64]waiter // by log index
	snapIndex uint64            // index of the latest checkpoint the log was cut at
	applied   uint64            // last index applied to the state machine
	reads     map[uint64]*readWaiter
	readCtx   uint64

	holding    bool           // inside Batch: Readys wait until it ends
	persisting bool           // a Ready is written and waiting for PersistDone
	dead       bool           // a storage error happened; the node does nothing more
	synced     raft.HardState // last hard state known durable
}

// Start opens the state machine and the WAL, reconciles them, rebuilds
// Raft and starts the tick loop.
//
// Reconciliation: the state machine comes back at some applied index A
// (its last checkpoint or later). Raft is rebuilt as if from a snapshot at
// A: log entries after A are kept if the log agrees with the state machine
// at A, and replayed as commits are learned. If the log ends before A, or
// disagrees at A (a crash after installing a leader's snapshot but before
// cutting the log), the log is dropped and Raft starts at A. If the log
// starts after A, entries the state machine never applied are gone and the
// node refuses to start (ErrLogGap, INV-12).
func Start(cfg Config, env Env, obs Observer) (*Node, error) {
	cfg = cfg.withDefaults()
	sm, err := openStateMachine(cfg, env.FS())
	if err != nil {
		return nil, fmt.Errorf("node %d: open state machine: %w", cfg.ID, err)
	}
	meta := raft.SnapshotMeta{Index: sm.Applied(), Term: sm.AppliedTerm()}
	if meta.Index > 0 && obs != nil {
		obs.Restored(cfg.ID, meta.Index, sm.Hash(), false)
	}
	var snap *raft.Snapshot
	if meta.Index > 0 {
		s, err := localSnapshot(cfg, sm, meta)
		if err != nil {
			return nil, fmt.Errorf("node %d: snapshot at start: %w", cfg.ID, err)
		}
		snap = &s
	}
	w, rp, err := wal.Open(env.FS(), cfg.Dir, cfg.WAL)
	if err != nil {
		return nil, fmt.Errorf("node %d: open wal: %w", cfg.ID, err)
	}
	hs, entries, err := rebuild(rp.Records, meta)
	if err != nil {
		return nil, fmt.Errorf("node %d: rebuild: %w", cfg.ID, err)
	}
	n := &Node{
		cfg:       cfg,
		env:       env,
		obs:       obs,
		wal:       w,
		synced:    hs,
		sm:        sm,
		waiters:   map[uint64]waiter{},
		snapIndex: meta.Index,
		applied:   meta.Index,
		reads:     map[uint64]*readWaiter{},
		raft: raft.New(raft.Config{
			ID:             cfg.ID,
			Peers:          cfg.Peers,
			ElectionTicks:  cfg.ElectionTicks,
			HeartbeatTicks: cfg.HeartbeatTicks,
			PreVote:        true,
			CheckQuorum:    true,
			Rand:           env.Rand(),
			SnapshotChunk:  cfg.SnapshotChunk,
		}, hs, meta, entries),
	}
	if snap != nil {
		n.raft.SetSnapshot(*snap) // so it can bring followers up to date if it leads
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

// Read serves a linearizable read without writing to the log (ReadIndex).
// done is called with the item once a majority has confirmed this node
// still leads and the state machine has caught up, or with ErrProposalLost
// if the node stops leading first.
func (n *Node) Read(key string, done func(kv.Result, error)) error {
	if n.dead {
		return raft.ErrNotLeader
	}
	n.readCtx++
	ctx := n.readCtx
	if err := n.raft.ReadIndex(ctx); err != nil {
		return err
	}
	n.reads[ctx] = &readWaiter{key: key, done: done}
	n.drain()
	return nil
}

// serveReads answers confirmed reads the state machine has caught up with,
// in the order they arrived (sorted, never in map order, so runs replay).
func (n *Node) serveReads() {
	for _, ctx := range sortedKeys(n.reads) {
		w := n.reads[ctx]
		if w.ready && w.index <= n.applied {
			delete(n.reads, ctx)
			it, ok := n.sm.Get(w.key)
			w.done(kv.Result{Status: kv.StatusOK, Found: ok, Item: it}, nil)
		}
	}
}

// failReads drops pending reads after losing leadership; clients retry.
func (n *Node) failReads() {
	for _, ctx := range sortedKeys(n.reads) {
		w := n.reads[ctx]
		delete(n.reads, ctx)
		w.done(kv.Result{}, ErrProposalLost)
	}
}

func sortedKeys(m map[uint64]*readWaiter) []uint64 {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// drain handles Readys until Raft has none, or one is waiting on the disk.
func (n *Node) drain() {
	if n.holding {
		return
	}
	for !n.dead && !n.persisting && n.raft.HasReady() {
		rd := n.raft.Ready()
		rd = n.sendEarly(rd)
		if n.cfg.SendBeforeFsync {
			rd = n.sendReplication(rd)
		}
		for _, p := range rd.SnapshotPieces {
			if err := n.receivePiece(p); err != nil {
				n.die(err)
				return
			}
		}
		if rd.Snapshot != nil {
			if err := n.install(rd.Snapshot.Meta); err != nil {
				n.die(err)
				return
			}
		}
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
		if err := n.maybeSnapshot(); err != nil {
			n.die(err)
			return
		}
	}
	if len(n.reads) > 0 && n.raft.Status().Role != raft.Leader {
		n.failReads()
	}
	// One bounded step of compaction per drain (with lsm ManualMaintenance,
	// optimisation A5): between Readys, never inside one, so no client waits
	// behind a whole compaction.
	if !n.dead && !n.persisting {
		n.sm.Maintain()
		if err := n.sm.Err(); err != nil {
			n.die(err)
		}
	}
}

// maybeSnapshot checkpoints the state machine once enough entries have
// been applied since the last checkpoint, then lets go of the log behind
// it. The log is only ever cut up to a checkpointed index: below that the
// state machine could not rebuild itself after a crash.
func (n *Node) maybeSnapshot() error {
	idx := n.sm.Applied()
	if idx == 0 || idx < n.snapIndex+n.cfg.SnapshotThreshold {
		return nil
	}
	if err := n.sm.Checkpoint(); err != nil {
		return err
	}
	snap, err := localSnapshot(n.cfg, n.sm, raft.SnapshotMeta{Index: idx, Term: n.sm.AppliedTerm()})
	if err != nil {
		return err
	}
	if err := n.rewriteWAL(idx); err != nil {
		return err
	}
	st := n.raft.Status()
	n.snapIndex = idx
	n.raft.SetSnapshot(snap)
	if idx > n.cfg.TrailingEntries {
		to := max(idx-n.cfg.TrailingEntries, st.SnapIndex)
		// Keep the log from any snapshot still being sent: that follower
		// continues from the log after it (M15).
		if floor := n.raft.SnapshotFloor(); floor > 0 {
			to = min(to, floor)
		}
		if to > st.SnapIndex {
			n.raft.Compact(to)
		}
	}
	return nil
}

// localSnapshot is what Raft sends followers that fell behind the log.
// With LazySnapshot (A6) it is a stream opened when a follower needs it,
// of the state as it is then (its point may be newer than meta; the log
// behind it is still there); otherwise the state serialised now.
func localSnapshot(cfg Config, sm StateMachine, meta raft.SnapshotMeta) (raft.Snapshot, error) {
	if cfg.LazySnapshot {
		return raft.Snapshot{Meta: meta, Open: sm.OpenStream}, nil
	}
	data, err := sm.Snapshot()
	if err != nil {
		return raft.Snapshot{}, err
	}
	return raft.Snapshot{Meta: meta, Data: data}, nil
}

// receivePiece feeds one received snapshot chunk to the state machine.
func (n *Node) receivePiece(p raft.SnapshotPiece) error {
	if p.Seq == 0 {
		if err := n.sm.BeginRestore(p.Meta); err != nil {
			return fmt.Errorf("snapshot %d: %w", p.Meta.Index, err)
		}
	}
	if err := n.sm.RestoreChunk(p.Data); err != nil {
		return fmt.Errorf("snapshot %d chunk %d: %w", p.Meta.Index, p.Seq, err)
	}
	return nil
}

// install restores the state machine from a snapshot received from the
// leader. The state machine makes the new state durable before Restore
// returns, and only then is the WAL cut, so a crash in between leaves
// either the old state or the new one (Start reconciles the log).
func (n *Node) install(meta raft.SnapshotMeta) error {
	if err := n.sm.FinishRestore(); err != nil {
		return fmt.Errorf("install snapshot %d: %w", meta.Index, err)
	}
	if got := n.sm.Applied(); got != meta.Index {
		return fmt.Errorf("install snapshot %d: state machine is at %d", meta.Index, got)
	}
	if n.obs != nil {
		n.obs.Restored(n.cfg.ID, meta.Index, n.sm.Hash(), true)
	}
	if err := n.rewriteWAL(meta.Index); err != nil {
		return err
	}
	n.snapIndex = meta.Index
	n.applied = meta.Index
	snap, err := localSnapshot(n.cfg, n.sm, meta)
	if err != nil {
		return err
	}
	n.raft.SetSnapshot(snap)
	// Proposals at indexes the snapshot covers will never be applied here.
	for _, idx := range sortedWaiters(n.waiters) {
		if idx <= meta.Index {
			w := n.waiters[idx]
			delete(n.waiters, idx)
			w.done(kv.Result{}, ErrProposalLost)
		}
	}
	return nil
}

func sortedWaiters(m map[uint64]waiter) []uint64 {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// rewriteWAL starts a new WAL segment holding the latest durable hard state
// and the durable entries after the snapshot, then removes every older
// segment. Writing them again is cheap (it is only the tail) and makes the
// new segment complete on its own.
func (n *Node) rewriteWAL(snapIndex uint64) error {
	seg, err := n.wal.Rotate()
	if err != nil {
		return err
	}
	recs := []wal.Record{{Type: wal.TypeHardState, Data: encodeHardState(n.synced)}}
	st := n.raft.Status()
	for i := snapIndex + 1; i <= st.Stabled; i++ {
		if e, ok := n.raft.Entry(i); ok {
			recs = append(recs, wal.Record{Type: wal.TypeEntry, Data: encodeEntry(e)})
		}
	}
	if _, err := n.wal.Append(recs...); err != nil {
		return err
	}
	if err := n.wal.Sync(); err != nil {
		return err
	}
	return n.wal.RemoveBefore(seg)
}

// persist writes a Ready's entries, then its hard state, and fsyncs. The
// order matters for torn writes: if the hard state survives, the entries
// before it in the file survived too.
func (n *Node) persist(rd raft.Ready) error {
	var recs []wal.Record
	for _, e := range rd.Entries {
		recs = append(recs, wal.Record{Type: wal.TypeEntry, Data: encodeEntry(e)})
	}
	if hs := rd.HardState; hs != nil {
		commitOnly := hs.Term == n.synced.Term && hs.Vote == n.synced.Vote
		if !(n.cfg.LazyCommit && commitOnly && len(rd.Entries) == 0) {
			recs = append(recs, wal.Record{Type: wal.TypeHardState, Data: encodeHardState(*hs)})
		}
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
		if n.dead {
			return
		}
	}
	for _, rs := range rd.ReadStates {
		if w := n.reads[rs.Ctx]; w != nil {
			w.index, w.ready = rs.Index, true
		}
	}
	n.raft.Advance(rd)
	n.serveReads()
}

// apply runs one committed entry through the state machine and answers
// whoever proposed it here.
func (n *Node) apply(e raft.Entry) {
	var r kv.Result
	if e.Type == raft.EntryNormal {
		r = n.sm.Apply(e.Index, e.Term, e.Data)
		if err := n.sm.Err(); err != nil {
			n.die(fmt.Errorf("apply %d: %w", e.Index, err))
			return
		}
	}
	n.applied = e.Index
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

// sendReplication sends the leader's outgoing log and snapshot messages at
// once, before the Ready is persisted, and returns the rest.
func (n *Node) sendReplication(rd raft.Ready) raft.Ready {
	kept := rd.Messages[:0:0]
	for _, m := range rd.Messages {
		if m.Type == raft.MsgApp || m.Type == raft.MsgSnap {
			n.env.Send(m.To, m)
		} else {
			kept = append(kept, m)
		}
	}
	rd.Messages = kept
	return rd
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

// Batch runs fn, then handles the resulting Readys once. Proposals made
// inside fn share one WAL write and one fsync: this is group commit. The
// server calls it with every client request that queued while the last
// fsync was running.
func (n *Node) Batch(fn func()) {
	n.holding = true
	fn()
	n.holding = false
	n.drain()
}

// Close stops the node and closes its WAL and state machine. The caller
// must make sure nothing else calls into the node afterwards.
func (n *Node) Close() error {
	n.dead = true
	return errors.Join(n.wal.Close(), n.sm.Close())
}

// Status returns Raft's status.
func (n *Node) Status() raft.Status { return n.raft.Status() }

// Entry returns the log entry at index i.
func (n *Node) Entry(i uint64) (raft.Entry, bool) { return n.raft.Entry(i) }

// SyncedHardState returns the last hard state known to be on disk.
func (n *Node) SyncedHardState() raft.HardState { return n.synced }

// StateHash returns the state machine's hash.
func (n *Node) StateHash() uint64 { return n.sm.Hash() }

// SnapIndex returns the index of the latest durable snapshot.
func (n *Node) SnapIndex() uint64 { return n.snapIndex }

// WALSegments returns how many WAL segments are on disk.
func (n *Node) WALSegments() int { return len(n.wal.Segments()) }

// SM returns the state machine, for local reads. A local read is only
// linearizable if the caller has made sure of it (ReadIndex, M6).
func (n *Node) SM() StateMachine { return n.sm }

// Dead reports whether the node stopped after a storage error.
func (n *Node) Dead() bool { return n.dead }
