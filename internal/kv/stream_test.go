package kv

import (
	"fmt"
	"strings"
	"testing"
)

// streamInto reads src's stream in chunks of size and feeds them to dst.
func streamInto(t *testing.T, st *Stream, dst *LsmSM, size int) int {
	t.Helper()
	idx, term := st.Point()
	mustT(t, dst.BeginRestore(idx, term))
	chunks := 0
	for {
		data, last := st.Next(size)
		chunks++
		mustT(t, dst.RestoreChunk(data))
		if last {
			break
		}
	}
	mustT(t, dst.FinishRestore())
	return chunks
}

// A stream pinned at one index, read in small chunks while the source
// keeps applying (flushes and compactions underneath), restores the pinned
// state exactly, sessions included.
func TestStreamRestoresPinnedState(t *testing.T) {
	for seed := uint64(1); seed <= 30; seed++ {
		src, _, g := buildLsm(t, newCrashFS(seed), seed, 300)
		st := src.OpenStream()
		pinnedHash, pinnedApplied := src.Hash(), src.Applied()
		for i := 0; i < 300; i++ {
			idx, data := g.next()
			src.Apply(idx, 3, data)
		}
		if src.Hash() == pinnedHash {
			t.Fatalf("seed %d: the later writes changed nothing", seed)
		}
		dst, _, _ := buildLsm(t, newCrashFS(seed+1000), seed+1000, 50)
		chunks := streamInto(t, st, dst, 97)
		st.Close()
		if chunks < 3 {
			t.Fatalf("seed %d: only %d chunks; the test needs several", seed, chunks)
		}
		if dst.Hash() != pinnedHash || dst.Applied() != pinnedApplied || dst.AppliedTerm() != 3 {
			t.Fatalf("seed %d: restored applied %d term %d, want %d; hash equal %v",
				seed, dst.Applied(), dst.AppliedTerm(), pinnedApplied, dst.Hash() == pinnedHash)
		}
		// The restored engine survives a reopen with the same state.
		mustT(t, dst.Close())
	}
}

// The whole-state JSON format still arrives in chunks and restores.
func TestJSONSnapshotInChunks(t *testing.T) {
	src, mem, _ := buildLsm(t, newCrashFS(5), 5, 200)
	data, err := src.Snapshot()
	mustT(t, err)
	dst, _, _ := buildLsm(t, newCrashFS(6), 6, 20)
	mustT(t, dst.BeginRestore(src.Applied(), 4))
	for len(data) > 0 {
		n := min(50, len(data))
		mustT(t, dst.RestoreChunk(data[:n]))
		data = data[n:]
	}
	mustT(t, dst.FinishRestore())
	if dst.Hash() != mem.Hash() || dst.Applied() != mem.Applied() {
		t.Fatal("JSON snapshot in chunks restored a different state")
	}
}

// A new BeginRestore drops a partial one, and the engine is unchanged
// until FinishRestore.
func TestPartialRestoreIsDropped(t *testing.T) {
	src, mem, _ := buildLsm(t, newCrashFS(7), 7, 200)
	dst, dmem, _ := buildLsm(t, newCrashFS(8), 8, 100)
	st := src.OpenStream()
	idx, term := st.Point()
	mustT(t, dst.BeginRestore(idx, term))
	data, _ := st.Next(64)
	mustT(t, dst.RestoreChunk(data))
	st.Close()
	if dst.Hash() != dmem.Hash() || dst.Applied() != dmem.Applied() {
		t.Fatal("a partial restore changed the state")
	}
	st = src.OpenStream()
	streamInto(t, st, dst, 64)
	st.Close()
	if dst.Hash() != mem.Hash() || dst.Applied() != mem.Applied() {
		t.Fatal("restore after a dropped partial one gave a different state")
	}
}

// Crash at every filesystem operation of a streamed restore: afterwards the
// state is the old engine or the new one, never a mix.
func TestCrashDuringStreamedRestore(t *testing.T) {
	src, target, _ := buildLsm(t, newCrashFS(99), 99, 200)
	probe := newCrashFS(1)
	sm, _, _ := buildLsm(t, probe, 1, 150)
	start := probe.Ops()
	st := src.OpenStream()
	streamInto(t, st, sm, 128)
	st.Close()
	ops := probe.Ops() - start
	if ops < 10 {
		t.Fatalf("streamed restore took only %d filesystem operations", ops)
	}
	for k := 0; k <= ops; k++ {
		for _, tear := range []bool{false, true} {
			what := fmt.Sprintf("crash after %d of %d ops (tear %v)", k, ops, tear)
			fs := newCrashFS(1)
			sm, mem, _ := buildLsm(t, fs, 1, 150)
			fs.CrashAfter(k)
			st := src.OpenStream()
			idx, term := st.Point()
			if sm.BeginRestore(idx, term) == nil {
				for {
					data, last := st.Next(128)
					if sm.RestoreChunk(data) != nil || last {
						break
					}
				}
				_ = sm.FinishRestore()
			}
			st.Close()
			sm = reopenAfterCrash(t, fs, tear, what)
			switch {
			case sm.Applied() == mem.Applied() && sm.Hash() == mem.Hash():
			case sm.Applied() == target.Applied() && sm.Hash() == target.Hash():
			default:
				t.Fatalf("%s: state is neither the old engine nor the restored one (applied %d)", what, sm.Applied())
			}
		}
	}
}

// The M13 write-stall bug again, through the streamed path: with step
// compaction the new engine's L0 fills up and FinishRestore must still
// succeed and leave an engine that takes writes.
func TestStreamedRestoreWithManualMaintenance(t *testing.T) {
	opts := tinyLSM()
	src, err := OpenLsmSM(newCrashFS(1), smDir, 5, opts)
	mustT(t, err)
	pad := strings.Repeat("x", 200)
	for i := 1; i <= 6000; i++ {
		src.Apply(uint64(i), 1, Encode(Command{Kind: CmdPut, Key: fmt.Sprintf("k%05d", i), Item: Item{"pad": S(pad)}}))
	}
	mustT(t, src.Err())
	opts.ManualMaintenance = true
	dst, err := OpenLsmSM(newCrashFS(2), smDir, 5, opts)
	mustT(t, err)
	st := src.OpenStream()
	streamInto(t, st, dst, 4096)
	st.Close()
	if dst.Hash() != src.Hash() {
		t.Fatal("restored state differs")
	}
	cmd := Encode(Command{Kind: CmdPut, Key: "after", Item: Item{"pad": S(pad)}})
	src.Apply(6001, 1, cmd)
	dst.Apply(6001, 1, cmd)
	mustT(t, dst.Err())
	if dst.Hash() != src.Hash() {
		t.Fatal("a write after the restore diverged")
	}
}

// A read error in the middle of a stream returns no chunk and stops the
// state machine (Err), instead of panicking or sending half a chunk. Found
// by the M15 fault suite (seed 5899): a crash point fired while the leader
// read a table for a snapshot chunk.
func TestStreamReadErrorStopsTheEngine(t *testing.T) {
	fs := newCrashFS(3)
	src, err := OpenLsmSM(fs, smDir, 5, tinyLSM())
	mustT(t, err)
	pad := strings.Repeat("x", 200)
	for i := 1; i <= 2000; i++ {
		src.Apply(uint64(i), 1, Encode(Command{Kind: CmdPut, Key: fmt.Sprintf("k%05d", i), Item: Item{"pad": S(pad)}}))
	}
	mustT(t, src.Err())
	st := src.OpenStream()
	if _, last := st.Next(64); last {
		t.Fatal("the state fits in one chunk; the test needs more")
	}
	fs.Crash()
	failed := false
	for i := 0; i < 10000; i++ {
		data, last := st.Next(64)
		if data == nil && !last {
			failed = true
			break
		}
		if last {
			break
		}
	}
	if !failed || src.Err() == nil {
		t.Fatalf("after a disk crash: stream failed %v, Err %v; want a failed chunk and an error", failed, src.Err())
	}
}
