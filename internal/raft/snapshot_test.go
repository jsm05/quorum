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

// A snapshot chunk out of order, or of a snapshot it has not started, is
// rejected with the chunk the follower actually wants; in-order chunks go
// to the driver as they arrive.
func TestOutOfOrderChunkIsRejected(t *testing.T) {
	r := voter(2, None)
	var got []byte
	step := func(seq uint64, last bool, data string) Message {
		r.Step(Message{Type: MsgSnap, From: 2, Term: 2, Snapshot: &SnapshotChunk{Index: 10, Term: 2, Seq: seq, Last: last, Data: []byte(data)}})
		rd := r.Ready()
		for _, p := range rd.SnapshotPieces {
			got = append(got, p.Data...)
		}
		if rd.Snapshot != nil && (string(got) != "abcdef" || rd.Snapshot.Meta.Index != 10) {
			t.Fatalf("Ready.Snapshot = %+v with %q, want index 10 and abcdef", rd.Snapshot, got)
		}
		r.Advance(rd)
		return rd.Messages[0]
	}
	if m := step(1, false, "cd"); !m.Reject || m.RejectHint != 0 {
		t.Fatalf("chunk 1 before chunk 0: reply %+v, want a rejection asking for 0", m)
	}
	if m := step(0, false, "ab"); m.Reject || m.RejectHint != 1 {
		t.Fatalf("chunk 0: reply %+v, want an ack asking for 1", m)
	}
	if m := step(2, true, "ef"); !m.Reject || m.RejectHint != 1 || m.Commit >= 10 {
		t.Fatalf("chunk 2 before 1: reply %+v, want a rejection asking for 1", m)
	}
	if m := step(0, false, "ab"); !m.Reject || m.RejectHint != 1 {
		t.Fatalf("duplicate chunk 0: reply %+v, want a rejection asking for 1", m)
	}
	step(1, false, "cd")
	if m := step(2, true, "ef"); m.Commit != 10 {
		t.Fatalf("last chunk: reply %+v, want commit 10", m)
	}
	if st := r.Status(); st.Commit != 10 || st.Applied != 10 || st.SnapIndex != 10 {
		t.Fatalf("after install: %+v", st)
	}
}

// countStream is a SnapshotStream of n one-byte chunks that records how
// many it produced and whether it was closed.
type countStream struct {
	meta    SnapshotMeta
	n, made int
	closed  *int
}

func (c *countStream) Meta() SnapshotMeta { return c.meta }
func (c *countStream) Close()             { *c.closed++ }
func (c *countStream) Next(int) ([]byte, bool) {
	c.made++
	return []byte{byte(c.made)}, c.made == c.n
}

// The leader keeps at most SnapshotWindow chunks in flight, sticks to the
// snapshot it started with when a newer one is taken, keeps the log from
// that snapshot on (SnapshotFloor), resends after a lost chunk without
// starting over, and closes the stream once the follower has installed it.
func TestSnapshotTransferWindowAndFloor(t *testing.T) {
	tn := newNet(t, 3, func(c *Config) { c.SnapshotWindow = 4 })
	l := tn.electLeader()
	f := ID(1)
	if f == l {
		f = 2
	}
	tn.isolate(f)
	for i := 0; i < 20; i++ {
		tn.nodes[l].Propose([]byte{byte(i)})
	}
	tn.deliver()
	r := tn.nodes[l]
	st := r.Status()
	e, _ := r.Entry(st.Applied)
	meta := SnapshotMeta{Index: st.Applied, Term: e.Term}
	opened, closed := 0, 0
	var streams []*countStream
	r.SetSnapshot(Snapshot{Meta: meta, Open: func() SnapshotStream {
		opened++
		s := &countStream{meta: meta, n: 40, closed: &closed}
		streams = append(streams, s)
		return s
	}})
	r.Compact(meta.Index)

	// Heal, but lose every reply from the follower for a while.
	tn.heal()
	tn.drop = func(m Message) bool { return m.Type == MsgSnapResp }
	for i := 0; i < 20 && opened == 0; i++ {
		tn.tickAll(1)
	}
	tn.tickAll(10) // heartbeats resend the window, they do not take new chunks
	if opened != 1 {
		t.Fatalf("opened %d streams, want 1", opened)
	}
	if got := r.SnapshotFloor(); got != streams[0].meta.Index {
		t.Fatalf("SnapshotFloor %d, want %d", got, streams[0].meta.Index)
	}
	if streams[0].made != 4 {
		t.Fatalf("made %d chunks with no acks, want exactly the window (4)", streams[0].made)
	}
	// A newer snapshot does not restart the transfer.
	for i := 0; i < 5; i++ {
		r.Propose([]byte{byte(100 + i)})
	}
	tn.deliver()
	st = r.Status()
	e, _ = r.Entry(st.Applied)
	r.SetSnapshot(Snapshot{Meta: SnapshotMeta{Index: st.Applied, Term: e.Term}, Open: func() SnapshotStream {
		opened++
		return &countStream{meta: SnapshotMeta{Index: st.Applied, Term: e.Term}, n: 40, closed: &closed}
	}})
	tn.drop = nil
	tn.tickAll(60)
	if opened != 1 {
		t.Fatalf("opened %d streams, want 1: a newer snapshot or a lost reply restarted the transfer", opened)
	}
	if closed != 1 {
		t.Fatalf("closed %d streams after install, want 1", closed)
	}
	if got := tn.snaps[f].Meta.Index; got != streams[0].meta.Index {
		t.Fatalf("follower installed index %d, want %d", got, streams[0].meta.Index)
	}
	if r.SnapshotFloor() != 0 {
		t.Fatalf("SnapshotFloor %d after the transfer, want 0", r.SnapshotFloor())
	}
	if tn.nodes[f].Status().Commit != r.Status().Commit {
		t.Fatalf("follower commit %d, leader %d", tn.nodes[f].Status().Commit, r.Status().Commit)
	}
}

// A follower that restarts in the middle of a transfer asks for chunk 0
// again, and the leader starts over with a fresh stream.
func TestTransferRestartsWhenFollowerForgets(t *testing.T) {
	r := voter(2, None)
	r.Step(Message{Type: MsgSnap, From: 2, Term: 2, Snapshot: &SnapshotChunk{Index: 10, Term: 2, Seq: 3, Data: []byte("x")}})
	m, _ := response(r)
	if !m.Reject || m.RejectHint != 0 {
		t.Fatalf("reply %+v, want a rejection asking for chunk 0", m)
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

// A follower part-way through one transfer of a snapshot starts over when
// a new transfer of the same snapshot begins (a new leader, or the same
// leader starting again), instead of asking for a chunk the new transfer
// has not reached. Found by the M15 fault suite (seed 1827): the follower
// asked for chunk 9 of the old transfer, the new one had sent 8, and the
// transfer stalled for good.
func TestNewTransferOfSameSnapshotStartsOver(t *testing.T) {
	r := voter(2, None)
	var pieces []SnapshotPiece
	step := func(stream, seq uint64, data string) Message {
		r.Step(Message{Type: MsgSnap, From: 2, Term: 2, Snapshot: &SnapshotChunk{Index: 10, Term: 2, Stream: stream, Seq: seq, Data: []byte(data)}})
		rd := r.Ready()
		pieces = append(pieces, rd.SnapshotPieces...)
		r.Advance(rd)
		return rd.Messages[0]
	}
	step(1, 0, "a")
	step(1, 1, "b")
	step(1, 2, "c")
	m := step(2, 0, "a") // a new transfer of the same snapshot
	if m.Reject || m.RejectHint != 1 || m.Context != 2 {
		t.Fatalf("reply %+v, want an ack of chunk 0 of transfer 2", m)
	}
	if last := pieces[len(pieces)-1]; last.Seq != 0 {
		t.Fatalf("driver got piece %+v, want a new chunk 0 so it starts over", last)
	}
	if m := step(1, 3, "d"); !m.Reject || m.RejectHint != 0 || m.Context != 1 {
		t.Fatalf("late chunk of the old transfer: reply %+v, want a rejection", m)
	}
}

// A reply overtaken by a newer one (the network reorders) is ignored: it
// does not restart the transfer. Found by the M15 fault suite (seed 1827),
// where reordered acks restarted the transfer about 70 times a second.
func TestReorderedSnapshotAckIsIgnored(t *testing.T) {
	tn := newNet(t, 3, func(c *Config) { c.SnapshotWindow = 4 })
	l := tn.electLeader()
	f := ID(1)
	if f == l {
		f = 2
	}
	tn.isolate(f)
	for i := 0; i < 20; i++ {
		tn.nodes[l].Propose([]byte{byte(i)})
	}
	tn.deliver()
	r := tn.nodes[l]
	st := r.Status()
	e, _ := r.Entry(st.Applied)
	meta := SnapshotMeta{Index: st.Applied, Term: e.Term}
	opened, closed := 0, 0
	r.SetSnapshot(Snapshot{Meta: meta, Open: func() SnapshotStream {
		opened++
		return &countStream{meta: meta, n: 20, closed: &closed}
	}})
	r.Compact(meta.Index)
	tn.heal()
	tn.drop = func(m Message) bool { return m.Type == MsgSnapResp } // we deliver the replies by hand
	for i := 0; i < 20 && opened == 0; i++ {
		tn.tickAll(1)
	}
	pr := r.prs[f]
	// Acks for chunks 0 and 1 arrive in the wrong order.
	r.Step(Message{Type: MsgSnapResp, From: f, Term: r.Status().Term, Index: meta.Index, Context: pr.streamID, RejectHint: 2})
	r.Step(Message{Type: MsgSnapResp, From: f, Term: r.Status().Term, Index: meta.Index, Context: pr.streamID, RejectHint: 1})
	if opened != 1 || pr.sbase != 2 {
		t.Fatalf("after a reordered ack: opened %d streams, window starts at %d; want 1 and 2", opened, pr.sbase)
	}
}

// A follower that already has the snapshot's last entry keeps the entries
// after it (Raft paper Figure 13, step 6). It may have acknowledged them,
// and the leader counts on that: found by the real-process campaign (seed
// 47), where a follower acked entries up to 20,009 while a snapshot at 20,007
// was in flight, dropped them on install, and the leader then took every
// rejection as stale and never sent them again.
func TestSnapshotKeepsEntriesAfterIt(t *testing.T) {
	for _, tc := range []struct {
		name     string
		snapTerm uint64
		wantLast uint64
	}{
		{"same term at the snapshot index: keep the tail", 2, 12},
		{"different term: replace the log", 3, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := voter(2, None)
			var ents []Entry
			for i := uint64(1); i <= 12; i++ {
				ents = append(ents, Entry{Index: i, Term: 2})
			}
			r.Step(Message{Type: MsgApp, From: 2, Term: 2, Index: 0, LogTerm: 0, Entries: ents, Commit: 5})
			r.Advance(r.Ready())
			r.Step(Message{Type: MsgSnap, From: 2, Term: 2, Snapshot: &SnapshotChunk{Index: 10, Term: tc.snapTerm, Stream: 1, Seq: 0, Last: true, Data: []byte("s")}})
			rd := r.Ready()
			if rd.Snapshot == nil || rd.Snapshot.Meta.Index != 10 {
				t.Fatalf("Ready snapshot %+v, want the one at 10 to install", rd.Snapshot)
			}
			r.Advance(rd)
			st := r.Status()
			if st.LastIndex != tc.wantLast || st.SnapIndex != 10 || st.Commit != 10 || st.Applied != 10 {
				t.Fatalf("after install: last %d, snap %d, commit %d, applied %d; want last %d, snap/commit/applied 10",
					st.LastIndex, st.SnapIndex, st.Commit, st.Applied, tc.wantLast)
			}
			if tc.wantLast == 12 && st.Stabled != 12 {
				t.Fatalf("stabled %d, want 12: the kept entries were already durable", st.Stabled)
			}
		})
	}
}
