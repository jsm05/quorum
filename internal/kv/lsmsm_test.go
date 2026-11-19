package kv

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/vfs"
)

const smDir = "sm"

// tinyLSM makes the engine flush and compact every few KiB. noWAL turns
// the engine's WAL off (ablation A3) for the tests that rerun with it.
func tinyLSM() lsm.Options {
	return lsm.Options{MemtableSize: 2048, L0CompactionTrigger: 2, BaseLevelSize: 1024, TableSize: 1024, DisableWAL: noWAL}
}

var noWAL bool

// The crash, restore and session tests again with the engine's WAL off:
// the Raft log is the only WAL and checkpoints flush the memtable.
func TestWithoutEngineWAL(t *testing.T) {
	noWAL = true
	defer func() { noWAL = false }()
	t.Run("crash during apply", TestCrashDuringApplyBatch)
	t.Run("crash during restore", TestCrashDuringRestore)
	t.Run("sessions survive reopen", TestSessionsSurviveReopen)
	t.Run("matches MemSM", TestLsmSMMatchesMemSM)
}

func newCrashFS(seed uint64) *vfs.CrashFS { return vfs.NewCrashFS(rand.New(rand.NewPCG(seed, 77))) }

func mustT(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// gen produces random commands for a few keys and sessions: puts, updates,
// deletes and gets with random conditions; registrations; retries,
// stale and unknown sessions; the odd invalid command.
type gen struct {
	rng      *rand.Rand
	sessions []uint64 // ids seen registered (some may be evicted since)
	seq      map[uint64]uint64
	index    uint64
}

func newGen(seed uint64) *gen {
	return &gen{rng: rand.New(rand.NewPCG(seed, 13)), seq: map[uint64]uint64{}}
}

func (g *gen) value() Value {
	switch g.rng.IntN(3) {
	case 0:
		return S(fmt.Sprintf("s%d", g.rng.IntN(4)))
	case 1:
		return N(int64(g.rng.IntN(20) - 5))
	}
	return Bool(g.rng.IntN(2) == 0)
}

func (g *gen) cond() *Cond {
	attrs := []string{"a", "b", "v"}
	var c Cond
	switch g.rng.IntN(5) {
	case 0:
		return nil
	case 1:
		c = Cond{Op: CondExists, Attr: attrs[g.rng.IntN(3)]}
	case 2:
		c = Cond{Op: CondNotExists, Attr: attrs[g.rng.IntN(3)]}
	case 3:
		v := g.value()
		ops := []CmpOp{CmpEq, CmpNe, CmpLt, CmpLe, CmpGt, CmpGe}
		c = Cond{Op: CondCmp, Attr: attrs[g.rng.IntN(3)], Cmp: ops[g.rng.IntN(len(ops))], Value: &v}
	default:
		a, b := g.cond(), g.cond()
		if a == nil || b == nil {
			return a
		}
		c = Cond{Op: CondOr, Args: []Cond{*a, *b}}
	}
	return &c
}

// next returns the data of the next log entry and its index.
func (g *gen) next() (uint64, []byte) {
	g.index++
	if len(g.sessions) == 0 || g.rng.IntN(15) == 0 {
		g.sessions = append(g.sessions, g.index)
		return g.index, Encode(Command{Kind: CmdRegister})
	}
	c := Command{Key: fmt.Sprintf("key%d", g.rng.IntN(6))}
	if g.rng.IntN(5) > 0 {
		c.Session = g.sessions[g.rng.IntN(len(g.sessions))]
		switch g.rng.IntN(10) {
		case 0: // a retry
		case 1: // stale
			if g.seq[c.Session] > 1 {
				g.seq[c.Session] -= 2
			}
		default:
			g.seq[c.Session]++
		}
		c.Seq = g.seq[c.Session]
		if c.Seq == 0 {
			c.Seq, g.seq[c.Session] = 1, 1
		}
		if g.rng.IntN(30) == 0 {
			c.Session = 999999 // unknown
		}
	}
	switch g.rng.IntN(8) {
	case 0, 1:
		c.Kind, c.Item = CmdPut, Item{"a": g.value(), "v": N(int64(g.rng.IntN(10)))}
	case 2, 3, 4:
		c.Kind = CmdUpdate
		c.Update = &Update{Add: []AddAction{{"v", int64(g.rng.IntN(7) - 3)}}}
		if g.rng.IntN(2) == 0 {
			c.Update.Set = []SetAction{{"b", g.value()}}
		}
		if g.rng.IntN(4) == 0 {
			c.Update.Remove = []string{"a"}
		}
		c.ReturnNew = g.rng.IntN(2) == 0
	case 5:
		c.Kind = CmdDelete
	case 6:
		c.Kind = CmdGet
	default:
		c.Kind = CmdUpdate // invalid: no actions
		c.Update = &Update{}
	}
	c.Cond = g.cond()
	return g.index, Encode(c)
}

// sameResult compares results the way a client sees them (JSON) plus Fresh.
func sameResult(a, b Result) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb) && a.Fresh == b.Fresh
}

// T10.1: the same committed log through MemSM and LsmSM gives identical
// results, state hashes and snapshots, including across clean reopens.
func TestLsmSMMatchesMemSM(t *testing.T) {
	n := 1000
	if testing.Short() {
		n = 100
	}
	for seed := uint64(1); seed <= uint64(n); seed++ {
		fs := newCrashFS(seed)
		mem := NewMemSM(5)
		sm, err := OpenLsmSM(fs, smDir, 5, tinyLSM())
		mustT(t, err)
		g := newGen(seed)
		for i := 0; i < 200; i++ {
			idx, data := g.next()
			want := mem.Apply(idx, data)
			got := sm.Apply(idx, 7, data)
			mustT(t, sm.Err())
			if !sameResult(got, want) {
				t.Fatalf("seed %d index %d: LsmSM %+v, MemSM %+v (command %s)", seed, idx, got, want, data)
			}
			if i%50 == 49 {
				if sm.Hash() != mem.Hash() {
					t.Fatalf("seed %d index %d: hashes differ", seed, idx)
				}
				mustT(t, sm.Close())
				sm, err = OpenLsmSM(fs, smDir, 5, tinyLSM())
				mustT(t, err)
				if sm.Applied() != idx || sm.AppliedTerm() != 7 {
					t.Fatalf("seed %d: reopened at applied %d term %d, want %d term 7", seed, sm.Applied(), sm.AppliedTerm(), idx)
				}
			}
		}
		if sm.Hash() != mem.Hash() {
			t.Fatalf("seed %d: final hashes differ", seed)
		}
		snap, err := sm.Snapshot()
		mustT(t, err)
		if string(snap) != string(mem.Snapshot()) {
			t.Fatalf("seed %d: snapshots differ:\n%s\n%s", seed, snap, mem.Snapshot())
		}
		mustT(t, sm.Close())
	}
}

// buildLsm applies count generated commands to an LsmSM and a MemSM twin,
// checkpoints, and returns both with the generator.
func buildLsm(t *testing.T, fs vfs.FS, seed uint64, count int) (*LsmSM, *MemSM, *gen) {
	sm, err := OpenLsmSM(fs, smDir, 5, tinyLSM())
	mustT(t, err)
	mem := NewMemSM(5)
	g := newGen(seed)
	for i := 0; i < count; i++ {
		idx, data := g.next()
		mem.Apply(idx, data)
		sm.Apply(idx, 3, data)
	}
	mustT(t, sm.Checkpoint())
	return sm, mem, g
}

func reopenAfterCrash(t *testing.T, fs *vfs.CrashFS, tear bool, what string) *LsmSM {
	t.Helper()
	fs.Crash()
	fs.Restart(vfs.RestartOptions{Tear: tear})
	sm, err := OpenLsmSM(fs, smDir, 5, tinyLSM())
	if err != nil {
		t.Fatalf("%s: reopen: %v", what, err)
	}
	return sm
}

// T10.2: crash at every filesystem operation of one apply and its
// checkpoint: the item change, the session update and the applied index
// land together or not at all.
func TestCrashDuringApplyBatch(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		probe := newCrashFS(seed)
		sm, _, g := buildLsm(t, probe, seed, 150)
		idx, data := g.next()
		start := probe.Ops()
		sm.Apply(idx, 3, data)
		mustT(t, sm.Checkpoint())
		ops := probe.Ops() - start
		for k := 0; k <= ops; k++ {
			for _, tear := range []bool{false, true} {
				what := fmt.Sprintf("seed %d: crash after %d of %d ops (tear %v)", seed, k, ops, tear)
				fs := newCrashFS(seed)
				sm, mem, g := buildLsm(t, fs, seed, 150)
				before, beforeApplied := mem.Hash(), mem.Applied()
				idx, data := g.next()
				mem.Apply(idx, data)
				fs.CrashAfter(k)
				sm.Apply(idx, 3, data)
				_ = sm.Checkpoint()
				sm = reopenAfterCrash(t, fs, tear, what)
				switch sm.Applied() {
				case beforeApplied:
					if sm.Hash() != before {
						t.Fatalf("%s: applied index says before, state says otherwise", what)
					}
				case idx:
					if sm.Hash() != mem.Hash() {
						t.Fatalf("%s: applied index says after, state says otherwise", what)
					}
				default:
					t.Fatalf("%s: applied %d, want %d or %d", what, sm.Applied(), beforeApplied, idx)
				}
			}
		}
	}
}

// T10.4: a snapshot pinned while writes go on still returns the pinned
// state; restoring it gives the pinned hash, in LsmSM and in MemSM.
func TestSnapshotStreamWhileWriting(t *testing.T) {
	for seed := uint64(1); seed <= 50; seed++ {
		fs := newCrashFS(seed)
		sm, _, g := buildLsm(t, fs, seed, 300)
		src := sm.OpenSnapshot()
		pinnedHash, pinnedApplied := sm.Hash(), sm.Applied()
		for i := 0; i < 300; i++ { // flushes and compactions happen underneath
			idx, data := g.next()
			sm.Apply(idx, 3, data)
		}
		b, err := src.Bytes()
		mustT(t, err)
		src.Close()
		if sm.Hash() == pinnedHash {
			t.Fatalf("seed %d: the later writes changed nothing; the test proves nothing", seed)
		}
		other, err := OpenLsmSM(newCrashFS(seed+1000), smDir, 5, tinyLSM())
		mustT(t, err)
		mustT(t, other.Restore(3, b))
		if other.Hash() != pinnedHash || other.Applied() != pinnedApplied {
			t.Fatalf("seed %d: restored hash or applied (%d) differ from the pinned state (%d)", seed, other.Applied(), pinnedApplied)
		}
		mem := NewMemSM(5)
		mustT(t, mem.Restore(b))
		if mem.Hash() != pinnedHash {
			t.Fatalf("seed %d: MemSM restored a different state", seed)
		}
	}
}

// T10.5: crash at every filesystem operation of Restore (new engine
// directory, pointer switch, old engine removed): afterwards the state is
// the old engine or the new one, never neither, never a mix.
func TestCrashDuringRestore(t *testing.T) {
	_, target, _ := buildLsm(t, newCrashFS(99), 99, 200)
	snap := target.Snapshot()
	probe := newCrashFS(1)
	sm, _, _ := buildLsm(t, probe, 1, 150)
	start := probe.Ops()
	mustT(t, sm.Restore(5, snap))
	ops := probe.Ops() - start
	if ops < 10 {
		t.Fatalf("restore took only %d filesystem operations", ops)
	}
	for k := 0; k <= ops; k++ {
		for _, tear := range []bool{false, true} {
			what := fmt.Sprintf("crash after %d of %d restore ops (tear %v)", k, ops, tear)
			fs := newCrashFS(1)
			sm, mem, _ := buildLsm(t, fs, 1, 150)
			fs.CrashAfter(k)
			_ = sm.Restore(5, snap)
			sm = reopenAfterCrash(t, fs, tear, what)
			switch {
			case sm.Applied() == mem.Applied() && sm.Hash() == mem.Hash():
			case sm.Applied() == target.Applied() && sm.Hash() == target.Hash() && sm.AppliedTerm() == 5:
			default:
				t.Fatalf("%s: state is neither the old engine nor the restored one (applied %d)", what, sm.Applied())
			}
			// The surviving engine keeps working.
			r := sm.Apply(sm.Applied()+1, 6, Encode(Command{Kind: CmdRegister}))
			mustT(t, sm.Err())
			if r.Status != StatusOK {
				t.Fatalf("%s: apply after recovery: %+v", what, r)
			}
		}
	}
}

// T10.7: the session table after a crash and reopen equals the one before,
// and retries are still deduplicated.
func TestSessionsSurviveReopen(t *testing.T) {
	for seed := uint64(1); seed <= 100; seed++ {
		fs := newCrashFS(seed)
		_, mem, g := buildLsm(t, fs, seed, 400) // checkpointed, then the open engine is lost in the crash
		sm := reopenAfterCrash(t, fs, seed%2 == 0, fmt.Sprintf("seed %d", seed))
		got, err := sm.Snapshot()
		mustT(t, err)
		if string(got) != string(mem.Snapshot()) {
			t.Fatalf("seed %d: state or sessions after reopen differ", seed)
		}
		for i := 0; i < 100; i++ {
			idx, data := g.next()
			if a, b := sm.Apply(idx, 3, data), mem.Apply(idx, data); !sameResult(a, b) {
				t.Fatalf("seed %d index %d after reopen: %+v vs %+v", seed, idx, a, b)
			}
		}
	}
}

// Found by the M13 W3 benchmark: with step compaction (A5) the engine runs
// with ManualMaintenance, so its Apply returns ErrWriteStall when L0 is full.
// Restore writes the whole snapshot through Apply into a fresh engine and
// must finish compaction itself instead of failing the install.
func TestRestoreLargeSnapshotWithManualMaintenance(t *testing.T) {
	src := NewMemSM(5)
	pad := strings.Repeat("x", 200)
	for i := 1; i <= 6000; i++ {
		r := src.Apply(uint64(i), Encode(Command{Kind: CmdPut, Key: fmt.Sprintf("k%05d", i), Item: Item{"v": N(int64(i)), "pad": S(pad)}}))
		if r.Status != StatusOK {
			t.Fatalf("source apply %d: %+v", i, r)
		}
	}
	snap := src.Snapshot()
	opts := tinyLSM()
	opts.ManualMaintenance = true
	sm, err := OpenLsmSM(newCrashFS(1), smDir, 5, opts)
	mustT(t, err)
	mustT(t, sm.Restore(2, snap))
	if sm.Hash() != src.Hash() || sm.Applied() != src.Applied() {
		t.Fatalf("restored applied %d, want %d; hashes equal %v", sm.Applied(), src.Applied(), sm.Hash() == src.Hash())
	}
	// The restored engine keeps taking writes (L0 may be at its limit).
	for i := 6001; i <= 7000; i++ {
		cmd := Encode(Command{Kind: CmdPut, Key: fmt.Sprintf("k%05d", i), Item: Item{"v": N(int64(i)), "pad": S(pad)}})
		src.Apply(uint64(i), cmd)
		sm.Apply(uint64(i), 2, cmd)
		mustT(t, sm.Err())
	}
	if sm.Hash() != src.Hash() {
		t.Fatal("writes after the restore diverged from MemSM")
	}
}
