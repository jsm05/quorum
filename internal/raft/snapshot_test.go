package raft

import (
	"bytes"
	"slices"
	"testing"
)

// snapshotAt makes node id take a snapshot of everything it has applied and
// compact its log up to there.
func (tn *testNet) snapshotAt(id ID, data []byte) SnapshotMeta {
	r := tn.nodes[id]
	st := r.Status()
	e, _ := r.Entry(st.Applied)
	meta := SnapshotMeta{Index: st.Applied, Term: e.Term}
	r.SetSnapshot(Snapshot{Meta: meta, Data: data})
	r.Compact(meta.Index)
	return meta
}

// tail returns a node's log terms after its snapshot index.
func (tn *testNet) tail(id ID) []uint64 {
	st := tn.nodes[id].Status()
	var out []uint64
	for i := st.SnapIndex + 1; i <= st.LastIndex; i++ {
		e, _ := tn.nodes[id].Entry(i)
		out = append(out, e.Term)
	}
	return out
}

// A follower that missed entries the leader has compacted away catches up
// from the snapshot, sent in 7-byte chunks, then from the log.
func TestFollowerCatchesUpFromSnapshot(t *testing.T) {
	for _, lossy := range []bool{false, true} {
		tn := newNet(t, 3, func(c *Config) { c.SnapshotChunk = 7 })
		l := tn.electLeader()
		f := ID(1)
		if f == l {
			f = 2
		}
		tn.isolate(f)
		for i := 0; i < 50; i++ {
			tn.nodes[l].Propose([]byte{byte(i)})
		}
		tn.deliver()
		data := bytes.Repeat([]byte("state-"), 20) // 120 bytes: 18 chunks
		meta := tn.snapshotAt(l, data)
		tn.heal()
		if lossy {
			// Lose every third chunk and duplicate nothing: heartbeats resend.
			n := 0
			tn.drop = func(m Message) bool {
				if m.Type == MsgSnap {
					n++
					return n%3 == 0
				}
				return false
			}
		}
		tn.tickAll(60)
		tn.drop = nil
		s := tn.snaps[f]
		if s.Meta != meta || !bytes.Equal(s.Data, data) {
			t.Fatalf("lossy=%v: follower installed %+v (%d bytes), want %+v (%d bytes)", lossy, s.Meta, len(s.Data), meta, len(data))
		}
		tn.nodes[l].Propose([]byte("after"))
		tn.tickAll(5)
		if got, want := tn.tail(f), tn.tail(l); !slices.Equal(got, want) {
			t.Fatalf("lossy=%v: follower tail %v, leader tail %v", lossy, got, want)
		}
		if tn.nodes[f].Status().Commit != tn.nodes[l].Status().Commit {
			t.Fatalf("lossy=%v: commit %d vs leader %d", lossy, tn.nodes[f].Status().Commit, tn.nodes[l].Status().Commit)
		}
	}
}

// A snapshot chunk from an older snapshot, or out of order, is answered with
// the offset the follower actually wants.
func TestOutOfOrderChunkIsRejected(t *testing.T) {
	r := voter(2, None)
	r.Step(Message{Type: MsgSnap, From: 2, Term: 2, Snapshot: &SnapshotChunk{Index: 10, Term: 2, Offset: 0, Total: 6, Data: []byte("abc")}})
	response(r)
	r.Step(Message{Type: MsgSnap, From: 2, Term: 2, Snapshot: &SnapshotChunk{Index: 10, Term: 2, Offset: 5, Total: 6, Data: []byte("f")}})
	m, _ := response(r)
	if m.Type != MsgSnapResp || m.RejectHint != 3 || m.Commit >= 10 {
		t.Fatalf("reply %+v, want SnapResp asking for offset 3", m)
	}
	r.Step(Message{Type: MsgSnap, From: 2, Term: 2, Snapshot: &SnapshotChunk{Index: 10, Term: 2, Offset: 3, Total: 6, Data: []byte("def")}})
	rd := r.Ready()
	if rd.Snapshot == nil || string(rd.Snapshot.Data) != "abcdef" || rd.Snapshot.Meta.Index != 10 {
		t.Fatalf("Ready.Snapshot = %+v, want the full 6 bytes at index 10", rd.Snapshot)
	}
	r.Advance(rd)
	if st := r.Status(); st.Commit != 10 || st.Applied != 10 || st.SnapIndex != 10 {
		t.Fatalf("after install: %+v", st)
	}
}

// A node restarts from a snapshot plus the log entries after it.
func TestRestartFromSnapshot(t *testing.T) {
	tn := newNet(t, 3, nil)
	l := tn.electLeader()
	for i := 0; i < 20; i++ {
		tn.nodes[l].Propose([]byte{byte(i)})
	}
	tn.deliver()
	meta := tn.snapshotAt(l, []byte("s"))
	tn.snaps[l] = Snapshot{Meta: meta, Data: []byte("s")}
	// The persisted log keeps only entries after the snapshot.
	var kept []Entry
	for _, e := range tn.logs[l] {
		if e.Index > meta.Index {
			kept = append(kept, e)
		}
	}
	tn.logs[l] = kept
	before := tn.nodes[l].Status()
	tn.restart(l)
	after := tn.nodes[l].Status()
	if after.SnapIndex != meta.Index || after.LastIndex != before.LastIndex || after.Commit < meta.Index || after.Applied != meta.Index {
		t.Fatalf("after restart %+v, before %+v", after, before)
	}
}

// Compacting with a trailing tail still lets a slightly slow follower catch
// up from the log, without a snapshot.
func TestTrailingEntriesAvoidSnapshot(t *testing.T) {
	tn := newNet(t, 3, nil)
	l := tn.electLeader()
	f := ID(1)
	if f == l {
		f = 2
	}
	tn.isolate(f)
	for i := 0; i < 30; i++ {
		tn.nodes[l].Propose([]byte{byte(i)})
	}
	tn.deliver()
	r := tn.nodes[l]
	st := r.Status()
	e, _ := r.Entry(st.Applied)
	r.SetSnapshot(Snapshot{Meta: SnapshotMeta{Index: st.Applied, Term: e.Term}, Data: []byte("s")})
	r.Compact(tn.nodes[f].Status().LastIndex) // keep exactly what the follower lacks
	tn.heal()
	tn.tickAll(5)
	if _, installed := tn.snaps[f]; installed {
		t.Fatal("follower got a snapshot although the log still had what it needed")
	}
	if tn.nodes[f].Status().Commit != tn.nodes[l].Status().Commit {
		t.Fatal("follower did not catch up from the log")
	}
}
