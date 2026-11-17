package raft

import (
	"errors"
	"slices"
	"testing"
)

// setState rewrites a node's persisted term and vote and restarts it.
func (tn *testNet) setState(id ID, term uint64, vote ID) {
	hs := tn.hs[id]
	hs.Term, hs.Vote = term, vote
	tn.hs[id] = hs
	tn.restart(id)
}

// T4.1: Raft paper Figure 7. A new leader brings each of the follower logs
// (a) to (f) into line with its own.
func TestFigure7(t *testing.T) {
	leader := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	cases := map[string][]uint64{
		"a": {1, 1, 1, 4, 4, 5, 5, 6, 6},
		"b": {1, 1, 1, 4},
		"c": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		"d": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		"e": {1, 1, 1, 4, 4, 4, 4},
		"f": {1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
	}
	for _, name := range []string{"a", "b", "c", "d", "e", "f"} {
		t.Run(name, func(t *testing.T) {
			// Node 3 holds a copy of the leader's log, so node 1 can win.
			tn := newNetWithLogs(t, 3, nil, map[ID][]uint64{1: leader, 2: cases[name], 3: leader})
			for i := 0; i < 20 && tn.nodes[1].Status().Role != Leader; i++ {
				tn.campaign(1)
				tn.deliver()
			}
			if tn.nodes[1].Status().Role != Leader {
				t.Fatal("node 1 never became leader")
			}
			tn.deliver()
			want := tn.logTerms(1)
			if got := tn.logTerms(2); !slices.Equal(got, want) {
				t.Fatalf("follower log %v, want %v", got, want)
			}
			if tn.nodes[2].Status().Commit != uint64(len(want)) {
				t.Fatalf("follower commit %d, want %d", tn.nodes[2].Status().Commit, len(want))
			}
		})
	}
}

// T4.2: Raft paper Figure 8, as a script. A leader must not commit an entry
// from an earlier term just because a majority has it: a later leader could
// still overwrite it. With planted bug B04 this test fails.
//
//	(a) S1 led term 2 and put index 2 (term 2) on S1 and S2.
//	(b) S5 led term 3 with votes from S3, S4, S5 and wrote index 2 (term 3)
//	    on itself only.
//	(c) S5 is down and S1 cannot reach S2. S1 wins term 4 with S3 and S4
//	    and copies index 2 (term 2) to them. Index 2 is now on a majority
//	    (S1, S3, S4), but it is not from term 4.
//	(d) S1 crashes before its term-4 entry reaches a majority. Time passes.
//	    S5 comes back, wins term 5 with S2, S3 and S4, and overwrites index
//	    2 with its term-3 entry everywhere.
//
// If S1 had committed index 2 at (c), two nodes would apply different
// commands at index 2.
func TestFigure8(t *testing.T) {
	tn := newNetWithLogs(t, 5, func(c *Config) { c.MaxEntriesPerMsg = 1 }, map[ID][]uint64{
		1: {1, 2}, 2: {1, 2}, 3: {1}, 4: {1}, 5: {1, 3},
	})
	tn.setState(3, 3, 5)
	tn.setState(4, 3, 5)
	tn.isolate(5)              // (b) is over: S5 is down
	tn.cut[[2]ID{1, 2}] = true // and S1 cannot reach S2

	// (c) S1 campaigns until it leads.
	for i := 0; i < 20 && tn.nodes[1].Status().Role != Leader; i++ {
		tn.campaign(1)
		for tn.nodes[1].Status().Role != Leader && tn.round() {
		}
	}
	if st := tn.nodes[1].Status(); st.Role != Leader || st.Term != 4 {
		t.Fatalf("S1: %+v, want leader of term 4", st)
	}
	// Replicate until S3 and S4 hold index 2, then let S1 hear their acks.
	has2 := func(id ID) bool { e, ok := tn.nodes[id].Entry(2); return ok && e.Term == 2 }
	for !(has2(3) && has2(4)) {
		if !tn.round() {
			t.Fatal("network went quiet before S3 and S4 got index 2")
		}
	}
	if _, ok := tn.nodes[3].Entry(3); ok {
		t.Fatal("script out of step: S3 already has index 3")
	}
	tn.round() // S1 processes the acks for index 2
	if c := tn.nodes[1].Status().Commit; c >= 2 {
		t.Errorf("S1 committed index %d although only an earlier-term entry is on a majority", c)
	}
	// (d) S1 crashes now. Anything it queued is lost.
	tn.drain(1) // whatever S1 would apply at this point counts
	tn.heal()
	tn.isolate(1)
	for _, id := range []ID{2, 3, 4} {
		tn.nodes[id].electionElapsed = tn.nodes[id].electionTicks // time passes: no leader heard from
	}

	for i := 0; i < 20 && tn.nodes[5].Status().Role != Leader; i++ {
		tn.campaign(5)
		tn.deliver()
	}
	if st := tn.nodes[5].Status(); st.Role != Leader || st.Term != 5 {
		t.Fatalf("S5: %+v, want leader of term 5", st)
	}
	tn.deliver()
	for _, id := range []ID{2, 3, 4} {
		if got, want := tn.logTerms(id), tn.logTerms(5); !slices.Equal(got, want) {
			t.Fatalf("S%d log %v, want S5's %v", id, got, want)
		}
	}
	tn.assertNoConflictingApplies()
}

// leaderOf5 builds node 1 of a 5-node cluster as leader of term 3 with log
// terms [1 1 2 3 3], without running an election.
func leaderOf5(stabled uint64, matches map[ID]uint64) *Raft {
	tn := &testNet{ids: []ID{1, 2, 3, 4, 5}}
	cfg := tn.config(1)
	var ents []Entry
	for i, term := range []uint64{1, 1, 2, 3, 3} {
		ents = append(ents, Entry{Index: uint64(i + 1), Term: term})
	}
	r := New(cfg, HardState{Term: 3, Vote: 1}, SnapshotMeta{}, ents)
	r.role = Leader
	r.lead = 1
	r.resetProgress()
	r.stabled = stabled
	for id, m := range matches {
		r.prs[id].match = m
	}
	return r
}

// T4.3: the commit rule. An index commits when a majority (counting the
// leader only for what it has durable) has it, and it is from the current
// term.
func TestCommitRule(t *testing.T) {
	tests := []struct {
		name    string
		stabled uint64
		matches map[ID]uint64
		want    uint64
	}{
		{"nobody else has anything", 5, nil, 0},
		{"majority at 5, current term", 5, map[ID]uint64{2: 5, 3: 5}, 5},
		{"majority at 3, but index 3 is from term 2", 5, map[ID]uint64{2: 3, 3: 3}, 0},
		{"majority at 4, current term", 5, map[ID]uint64{2: 4, 3: 4}, 4},
		{"leader not durable yet, followers are", 2, map[ID]uint64{2: 5, 3: 5, 4: 5, 5: 5}, 5},
		{"leader not durable, only one follower", 2, map[ID]uint64{2: 5}, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := leaderOf5(tc.stabled, tc.matches)
			r.maybeCommit()
			if r.commit != tc.want {
				t.Fatalf("commit = %d, want %d", r.commit, tc.want)
			}
		})
	}
	t.Run("commit never goes back", func(t *testing.T) {
		r := leaderOf5(5, map[ID]uint64{2: 5, 3: 5})
		r.maybeCommit()
		for _, pr := range r.prs {
			pr.match = 0
		}
		r.maybeCommit()
		if r.commit != 5 {
			t.Fatalf("commit = %d after matches dropped, want 5", r.commit)
		}
	})
}

// T4.5: a follower 10,000 entries behind, with 5 conflicting terms in its
// log, catches up in fewer than 30 round trips.
func TestFarBehindFollowerCatchesUp(t *testing.T) {
	leader := make([]uint64, 10000)
	for i := range leader {
		leader[i] = 1
		if i >= 100 {
			leader[i] = 7
		}
	}
	follower := slices.Clone(leader[:100])
	for term := uint64(2); term <= 6; term++ { // 5 conflicting terms, 10 entries each
		for j := 0; j < 10; j++ {
			follower = append(follower, term)
		}
	}
	tn := newNetWithLogs(t, 3, nil, map[ID][]uint64{1: leader, 2: follower, 3: leader})
	for i := 0; i < 20 && tn.nodes[1].Status().Role != Leader; i++ {
		tn.campaign(1)
		for tn.nodes[1].Status().Role != Leader && tn.round() {
		}
	}
	if tn.nodes[1].Status().Role != Leader {
		t.Fatal("node 1 never became leader")
	}
	start := tn.rounds
	want := 0
	for {
		if !tn.round() {
			break
		}
		want = len(tn.logTerms(1))
		if st := tn.nodes[2].Status(); st.LastIndex == uint64(want) && slices.Equal(tn.logTerms(2), tn.logTerms(1)) {
			break
		}
	}
	trips := (tn.rounds - start + 1) / 2
	if !slices.Equal(tn.logTerms(2), tn.logTerms(1)) {
		t.Fatal("follower never caught up")
	}
	t.Logf("caught up %d entries in %d round trips", want, trips)
	if trips >= 30 {
		t.Fatalf("%d round trips, want fewer than 30", trips)
	}
}

// T4.7: duplicated and reordered AppendEntries change nothing.
func TestDuplicateAndStaleAppends(t *testing.T) {
	r := voter(2, None)
	ents := []Entry{{Index: 1, Term: 2, Data: []byte("a")}, {Index: 2, Term: 2, Data: []byte("b")}, {Index: 3, Term: 2, Data: []byte("c")}}
	full := Message{Type: MsgApp, From: 2, Term: 2, Index: 0, LogTerm: 0, Entries: ents, Commit: 1}
	partial := Message{Type: MsgApp, From: 2, Term: 2, Index: 0, LogTerm: 0, Entries: ents[:1], Commit: 1}

	r.Step(full)
	r.Step(full)    // duplicate
	r.Step(partial) // an older message arriving late must not cut entries 2 and 3
	if st := r.Status(); st.LastIndex != 3 || st.Commit != 1 {
		t.Fatalf("after duplicate and stale appends: last %d commit %d, want 3 and 1", st.LastIndex, st.Commit)
	}
	for i := uint64(1); i <= 3; i++ {
		if e, _ := r.Entry(i); string(e.Data) != string(ents[i-1].Data) {
			t.Fatalf("entry %d = %q, want %q", i, e.Data, ents[i-1].Data)
		}
	}
}

// T4.9: a new leader appends a no-op in its own term; earlier-term entries
// only commit once that no-op is on a majority.
func TestNewLeaderAppendsNoOp(t *testing.T) {
	tn := newNetWithLogs(t, 3, nil, map[ID][]uint64{1: {1, 1}, 2: {1, 1}, 3: {1, 1}})
	l := tn.electLeader()
	st := tn.nodes[l].Status()
	e, ok := tn.nodes[l].Entry(3)
	if !ok || e.Type != EntryNoOp || e.Term != st.Term {
		t.Fatalf("index 3 = %+v, want a no-op from term %d", e, st.Term)
	}
	for _, id := range tn.ids {
		if c := tn.nodes[id].Status().Commit; c != 3 {
			t.Fatalf("node %d commit %d, want 3", id, c)
		}
	}
}

func TestProposeReplicatesAndApplies(t *testing.T) {
	tn := newNet(t, 3, nil)
	l := tn.electLeader()
	for i := 0; i < 20; i++ {
		if _, _, err := tn.nodes[l].Propose([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	tn.deliver()
	for _, id := range tn.ids {
		var cmds int
		for _, e := range tn.applied[id] {
			if e.Type == EntryNormal {
				cmds++
			}
		}
		if cmds != 20 {
			t.Fatalf("node %d applied %d commands, want 20", id, cmds)
		}
	}
	tn.assertNoConflictingApplies()

	var follower ID
	for _, id := range tn.ids {
		if id != l {
			follower = id
		}
	}
	if _, _, err := tn.nodes[follower].Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower Propose: %v, want ErrNotLeader", err)
	}
}

// After a restart a node applies its committed entries again, the same ones.
func TestRestartReappliesCommitted(t *testing.T) {
	tn := newNet(t, 3, nil)
	l := tn.electLeader()
	for i := 0; i < 5; i++ {
		tn.nodes[l].Propose([]byte{byte(i)})
	}
	tn.deliver()
	tn.tickAll(3)
	for _, id := range tn.ids {
		before := slices.Clone(tn.applied[id])
		tn.restart(id)
		tn.drain(id)
		if len(tn.applied[id]) == 0 || len(tn.applied[id]) > len(before) {
			t.Fatalf("node %d re-applied %d entries, had applied %d", id, len(tn.applied[id]), len(before))
		}
		for i, e := range tn.applied[id] {
			if e.Index != before[i].Index || e.Term != before[i].Term {
				t.Fatalf("node %d re-applied a different entry at %d", id, e.Index)
			}
		}
	}
}
