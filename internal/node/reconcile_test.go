package node

import (
	"math/rand/v2"
	"testing"

	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/vfs"
)

// restoreRecorder remembers where the state machine came back at start.
type restoreRecorder struct{ index uint64 }

func (r *restoreRecorder) Applied(raft.ID, raft.Entry, kv.Result) {}
func (r *restoreRecorder) Restored(_ raft.ID, index, _ uint64, installed bool) {
	if !installed {
		r.index = index
	}
}

func lsmConfig() Config {
	return Config{ID: 0, Peers: []raft.ID{0}, Engine: EngineLSM, SnapshotThreshold: 1 << 30,
		LSM: lsm.Options{MemtableSize: 1 << 20}}
}

// runCredits starts a single-node LSM node on fs, registers a session and
// applies count credits to "a", and returns the node.
func runCredits(t *testing.T, fs *vfs.CrashFS, cfg Config, count int) *Node {
	t.Helper()
	env := &fakeEnv{fs: fs}
	n, err := Start(cfg, env, nil)
	if err != nil {
		t.Fatal(err)
	}
	env.runTimers(100)
	var sess uint64
	n.Propose(kv.Encode(kv.Command{Kind: kv.CmdRegister}), func(r kv.Result, _ error) { sess = r.Session })
	for i := 1; i <= count; i++ {
		n.Propose(kv.Encode(kv.Command{Kind: kv.CmdUpdate, Session: sess, Seq: uint64(i), Key: "a",
			Update: &kv.Update{Add: []kv.AddAction{{Attr: "v", Delta: 1}}}}), nil)
	}
	return n
}

func restart(t *testing.T, fs *vfs.CrashFS, cfg Config) (*Node, uint64) {
	t.Helper()
	fs.Crash()
	fs.Restart(vfs.RestartOptions{})
	rec := &restoreRecorder{}
	n, err := Start(cfg, &fakeEnv{fs: fs}, rec)
	if err != nil {
		t.Fatal(err)
	}
	return n, rec.index
}

// T10.3: restart reconciliation between the engine and the log.
func TestRestartReconciliation(t *testing.T) {
	// Engine behind the log: nothing was checkpointed, so the engine lost
	// its unsynced tail in the crash. The log replays it.
	t.Run("engine behind log", func(t *testing.T) {
		fs := vfs.NewCrashFS(rand.New(rand.NewPCG(1, 1)))
		n := runCredits(t, fs, lsmConfig(), 30)
		last, before := n.Status().Applied, n.StateHash()
		n2, at := restart(t, fs, lsmConfig())
		if at >= last {
			t.Fatalf("engine came back at %d, log ends at %d: not behind, test proves nothing", at, last)
		}
		if n2.Status().Applied != last || n2.StateHash() != before {
			t.Fatalf("after replay: applied %d (want %d), state equal %v", n2.Status().Applied, last, n2.StateHash() == before)
		}
		if it, _ := n2.SM().Get("a"); it["v"].N != 30 {
			t.Fatalf("v = %d, want 30", it["v"].N)
		}
	})

	// Engine equal to the log: checkpointed right before the crash.
	t.Run("engine equal to log", func(t *testing.T) {
		fs := vfs.NewCrashFS(rand.New(rand.NewPCG(1, 1)))
		n := runCredits(t, fs, lsmConfig(), 30)
		if err := n.SM().Checkpoint(); err != nil {
			t.Fatal(err)
		}
		applied, before := n.SM().Applied(), n.StateHash()
		n2, at := restart(t, fs, lsmConfig())
		if at != applied || n2.StateHash() != before {
			t.Fatalf("engine came back at %d (want %d), state equal %v", at, applied, n2.StateHash() == before)
		}
	})

	// Engine ahead of the log: a leader's snapshot was installed into the
	// engine, then the node crashed before cutting its log. The log (which
	// ends far before the snapshot) is dropped and Raft starts at the
	// snapshot.
	t.Run("engine ahead of log", func(t *testing.T) {
		src := runCredits(t, vfs.NewCrashFS(rand.New(rand.NewPCG(2, 2))), lsmConfig(), 40)
		snapData, err := src.SM().Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		snapIndex, snapTerm, want := src.SM().Applied(), src.SM().AppliedTerm(), src.StateHash()

		fs := vfs.NewCrashFS(rand.New(rand.NewPCG(1, 1)))
		n := runCredits(t, fs, lsmConfig(), 5)
		if last := n.Status().LastIndex; last >= snapIndex {
			t.Fatalf("setup: log ends at %d, snapshot at %d", last, snapIndex)
		}
		if err := n.SM().Restore(snapTerm, snapData); err != nil { // durable, but the WAL is not cut
			t.Fatal(err)
		}
		n2, at := restart(t, fs, lsmConfig())
		st := n2.Status()
		if at != snapIndex || st.SnapIndex != snapIndex || st.Applied != snapIndex || n2.StateHash() != want {
			t.Fatalf("came back at %d, raft snapshot %d applied %d (want %d), state equal %v", at, st.SnapIndex, st.Applied, snapIndex, n2.StateHash() == want)
		}
	})
}

// The same node test as TestSnapshotAndRestart, on the LSM: checkpoints
// cut the WAL, and the state survives a crash.
func TestSnapshotAndRestartLSM(t *testing.T) {
	fs := vfs.NewCrashFS(rand.New(rand.NewPCG(1, 1)))
	cfg := lsmConfig()
	cfg.SnapshotThreshold, cfg.TrailingEntries = 10, 2
	cfg.LSM = lsm.Options{MemtableSize: 2048, L0CompactionTrigger: 2, BaseLevelSize: 1024, TableSize: 1024}
	n := runCredits(t, fs, cfg, 60)
	if n.SnapIndex() < 50 || n.WALSegments() > 2 {
		t.Fatalf("snapshot index %d, %d WAL segments", n.SnapIndex(), n.WALSegments())
	}
	before := n.StateHash()
	n2, _ := restart(t, fs, cfg)
	if n2.StateHash() != before {
		t.Fatal("state after restart differs")
	}
	if it, _ := n2.SM().Get("a"); it["v"].N != 60 {
		t.Fatalf("v = %d, want 60", it["v"].N)
	}
}
