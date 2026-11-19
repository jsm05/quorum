package node

import (
	"fmt"

	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/vfs"
)

// StateMachine is what the node needs from storage (DESIGN 8.3). Both
// implementations keep the same promise: after a crash, the state machine
// comes back at some applied index with exactly the state for that index,
// at or after the last Checkpoint. The node replays the rest from its log,
// and only cuts the log up to a checkpointed index.
type StateMachine interface {
	Apply(index, term uint64, data []byte) kv.Result
	Get(key string) (kv.Item, bool)
	CondHolds(key string, c *kv.Cond) bool // planted bug B10 only
	Preview(data []byte) kv.Result         // planted bug B03 only
	Hash() uint64
	Applied() uint64     // last index applied
	AppliedTerm() uint64 // term of that entry
	Snapshot() ([]byte, error)
	Checkpoint() error                      // make everything applied durable
	Restore(term uint64, data []byte) error // replace the state, durably
	Err() error                             // a storage error; the node must stop
	Maintain()                              // a bounded step of background work (compaction)
	Close() error
}

// Engines for Config.Engine.
const (
	EngineMem = "mem" // kv.MemSM, made durable by writing a snapshot file
	EngineLSM = "lsm" // kv.LsmSM
)

func openStateMachine(cfg Config, fs vfs.FS) (StateMachine, error) {
	switch cfg.Engine {
	case "", EngineMem:
		return openMemEngine(fs, cfg.SnapDir, cfg.MaxSessions)
	case EngineLSM:
		return kv.OpenLsmSM(fs, cfg.EngineDir, cfg.MaxSessions, cfg.LSM)
	}
	return nil, fmt.Errorf("unknown engine %q", cfg.Engine)
}

// memEngine is the in-memory state machine with the M6 snapshot file as
// its durable form: Checkpoint writes the whole state to the file, and
// opening loads it.
type memEngine struct {
	*kv.MemSM
	fs   vfs.FS
	dir  string
	term uint64
}

func openMemEngine(fs vfs.FS, dir string, maxSessions int) (*memEngine, error) {
	e := &memEngine{MemSM: kv.NewMemSM(maxSessions), fs: fs, dir: dir}
	snap, err := loadSnapshot(fs, dir)
	if err != nil {
		return nil, err
	}
	if snap != nil {
		if err := e.MemSM.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("restore snapshot %d: %w", snap.Meta.Index, err)
		}
		e.term = snap.Meta.Term
	}
	return e, nil
}

func (e *memEngine) Apply(index, term uint64, data []byte) kv.Result {
	e.term = term
	return e.MemSM.Apply(index, data)
}

func (e *memEngine) AppliedTerm() uint64       { return e.term }
func (e *memEngine) Snapshot() ([]byte, error) { return e.MemSM.Snapshot(), nil }
func (e *memEngine) Err() error                { return nil }
func (e *memEngine) Maintain()                 {}
func (e *memEngine) Close() error              { return nil }

func (e *memEngine) Checkpoint() error {
	return saveSnapshot(e.fs, e.dir, raft.Snapshot{
		Meta: raft.SnapshotMeta{Index: e.Applied(), Term: e.term},
		Data: e.MemSM.Snapshot(),
	})
}

// Restore makes the snapshot file durable first, then switches the state:
// a crash in between leaves the file, which is what Start loads.
func (e *memEngine) Restore(term uint64, data []byte) error {
	next := kv.NewMemSM(1)
	if err := next.Restore(data); err != nil {
		return err
	}
	if err := saveSnapshot(e.fs, e.dir, raft.Snapshot{Meta: raft.SnapshotMeta{Index: next.Applied(), Term: term}, Data: data}); err != nil {
		return err
	}
	e.MemSM, e.term = next, term
	return nil
}
