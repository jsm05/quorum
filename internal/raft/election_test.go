package raft

import (
	"math/rand/v2"
	"testing"
)

// voter builds node 1 of {1,2,3} with the given persisted state.
func voter(term uint64, vote ID, logTerms ...uint64) *Raft {
	var ents []Entry
	for i, t := range logTerms {
		ents = append(ents, Entry{Index: uint64(i + 1), Term: t})
	}
	cfg := Config{
		ID: 1, Peers: []ID{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 2,
		PreVote: true, Rand: rand.New(rand.NewPCG(1, 1)),
	}
	return New(cfg, HardState{Term: term, Vote: vote}, SnapshotMeta{}, ents)
}

// response returns the first message in the next Ready, if any.
func response(r *Raft) (Message, bool) {
	if !r.HasReady() {
		return Message{}, false
	}
	rd := r.Ready()
	r.Advance(rd)
	if len(rd.Messages) == 0 {
		return Message{}, false
	}
	return rd.Messages[0], true
}

// TestVoteTable is T3.8: when a node grants a vote or pre-vote, and what
// that does to its term and vote.
func TestVoteTable(t *testing.T) {
	type outcome int
	const (
		grant outcome = iota
		reject
		ignore // no reply at all
	)
	tests := []struct {
		name     string
		r        func() *Raft
		msg      Message
		want     outcome
		wantTerm uint64
		wantVote ID
	}{
		{"higher term, no vote, logs equal", func() *Raft { return voter(1, None, 1) },
			Message{Type: MsgVote, From: 2, Term: 2, Index: 1, LogTerm: 1}, grant, 2, 2},
		{"higher term, candidate log has older last term", func() *Raft { return voter(2, None, 1, 2) },
			Message{Type: MsgVote, From: 2, Term: 3, Index: 5, LogTerm: 1}, reject, 3, None},
		{"higher term, same last term, candidate log shorter", func() *Raft { return voter(1, None, 1, 1) },
			Message{Type: MsgVote, From: 2, Term: 2, Index: 1, LogTerm: 1}, reject, 2, None},
		{"higher term, candidate log longer", func() *Raft { return voter(1, None, 1) },
			Message{Type: MsgVote, From: 2, Term: 2, Index: 3, LogTerm: 1}, grant, 2, 2},
		{"same term, already voted for someone else", func() *Raft { return voter(2, 3) },
			Message{Type: MsgVote, From: 2, Term: 2}, reject, 2, 3},
		{"same term, already voted for this candidate", func() *Raft { return voter(2, 2) },
			Message{Type: MsgVote, From: 2, Term: 2}, grant, 2, 2},
		{"lower term", func() *Raft { return voter(3, None) },
			Message{Type: MsgVote, From: 2, Term: 2}, reject, 3, None},
		{"same term, voter already follows a leader", func() *Raft {
			r := voter(2, None)
			r.Step(Message{Type: MsgApp, From: 3, Term: 2})
			response(r)
			return r
		}, Message{Type: MsgVote, From: 2, Term: 2}, reject, 2, None},
		{"higher term while hearing from a leader (thesis 4.2.3)", func() *Raft {
			r := voter(2, None)
			r.Step(Message{Type: MsgApp, From: 3, Term: 2})
			response(r)
			return r
		}, Message{Type: MsgVote, From: 2, Term: 5}, ignore, 2, None},
		{"pre-vote for next term ignores the current vote, changes nothing", func() *Raft { return voter(2, 3, 1) },
			Message{Type: MsgPreVote, From: 2, Term: 3, Index: 1, LogTerm: 1}, grant, 2, 3},
		{"pre-vote with a stale log", func() *Raft { return voter(2, None, 1, 2) },
			Message{Type: MsgPreVote, From: 2, Term: 3, Index: 1, LogTerm: 1}, reject, 2, None},
		{"pre-vote while hearing from a leader", func() *Raft {
			r := voter(2, None)
			r.Step(Message{Type: MsgApp, From: 3, Term: 2})
			response(r)
			return r
		}, Message{Type: MsgPreVote, From: 2, Term: 3}, ignore, 2, None},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.r()
			r.Step(tc.msg)
			m, ok := response(r)
			got := ignore
			if ok {
				wantType := MsgVoteResp
				if tc.msg.Type == MsgPreVote {
					wantType = MsgPreVoteResp
				}
				if m.Type != wantType || m.To != tc.msg.From {
					t.Fatalf("reply %v to %d, want %v to %d", m.Type, m.To, wantType, tc.msg.From)
				}
				got = grant
				if m.Reject {
					got = reject
				}
			}
			if got != tc.want {
				t.Fatalf("outcome %d, want %d (0 grant, 1 reject, 2 ignore)", got, tc.want)
			}
			st := r.Status()
			if st.Term != tc.wantTerm || st.Vote != tc.wantVote {
				t.Fatalf("after: term %d vote %d, want term %d vote %d", st.Term, st.Vote, tc.wantTerm, tc.wantVote)
			}
		})
	}
}

// A vote reply is only handed out in the same Ready as the hard state that
// records the vote, so the driver persists the vote before sending it.
func TestVoteIsPersistedWithItsReply(t *testing.T) {
	r := voter(1, None)
	r.Step(Message{Type: MsgVote, From: 2, Term: 2})
	rd := r.Ready()
	if rd.HardState == nil || rd.HardState.Vote != 2 || rd.HardState.Term != 2 {
		t.Fatalf("hard state %+v, want term 2 vote 2", rd.HardState)
	}
	if len(rd.Messages) != 1 || rd.Messages[0].Reject {
		t.Fatalf("messages %+v, want one granted vote", rd.Messages)
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	tn := newNet(t, 1, nil)
	if l := tn.electLeader(); l != 1 {
		t.Fatalf("leader %d, want 1", l)
	}
}

func TestElectsOneLeader(t *testing.T) {
	for _, n := range []int{3, 5} {
		tn := newNet(t, n, nil)
		l := tn.electLeader()
		term := tn.nodes[l].Status().Term
		tn.tickAll(5) // a few heartbeats
		for _, id := range tn.ids {
			st := tn.nodes[id].Status()
			if st.Term != term || st.Lead != l {
				t.Fatalf("n=%d: node %d has term %d lead %d, want %d and %d", n, id, st.Term, st.Lead, term, l)
			}
		}
		if ls := tn.leaders(); len(ls) != 1 {
			t.Fatalf("n=%d: leaders %v", n, ls)
		}
	}
}

func TestLeaderStepsDownOnHigherTerm(t *testing.T) {
	tn := newNet(t, 3, nil)
	l := tn.electLeader()
	r := tn.nodes[l]
	term := r.Status().Term
	r.Step(Message{Type: MsgApp, From: 99, Term: term + 1})
	if st := r.Status(); st.Role != Follower || st.Term != term+1 || st.Lead != 99 {
		t.Fatalf("after higher-term append: %+v", st)
	}
}

func TestCandidateStepsDownOnSameTermAppend(t *testing.T) {
	tn := newNet(t, 3, func(c *Config) { c.PreVote = false })
	tn.isolate(1)
	tn.tick(1, 30) // node 1 becomes a candidate on its own
	r := tn.nodes[1]
	st := r.Status()
	if st.Role != Candidate {
		t.Fatalf("role %v, want Candidate", st.Role)
	}
	r.Step(Message{Type: MsgApp, From: 2, Term: st.Term})
	if st2 := r.Status(); st2.Role != Follower || st2.Lead != 2 {
		t.Fatalf("after same-term append: %+v", st2)
	}
}

// Raft-level version of T3.12: with PreVote, a node cut off from the others
// cannot win a pre-vote, so it never bumps its term, and when it comes back
// the leader stays.
func TestPreVoteIsolatedNodeDoesNotDisrupt(t *testing.T) {
	tn := newNet(t, 3, nil)
	l := tn.electLeader()
	term := tn.nodes[l].Status().Term
	var f ID
	for _, id := range tn.ids {
		if id != l {
			f = id
			break
		}
	}
	tn.isolate(f)
	tn.tickAll(200)
	if st := tn.nodes[f].Status(); st.Term != term {
		t.Fatalf("isolated node's term went %d -> %d", term, st.Term)
	}
	tn.heal()
	tn.tickAll(20)
	if ls := tn.leaders(); len(ls) != 1 || ls[0] != l || tn.nodes[l].Status().Term != term {
		t.Fatalf("leader changed: leaders %v, term %d (was %d at %d)", ls, tn.nodes[l].Status().Term, term, l)
	}
}

// Without PreVote the same scenario does disrupt: the isolated node keeps
// raising its term, and when it returns it forces the leader to step down.
// This is what PreVote exists to prevent.
func TestWithoutPreVoteIsolatedNodeDisrupts(t *testing.T) {
	tn := newNet(t, 3, func(c *Config) { c.PreVote = false })
	l := tn.electLeader()
	term := tn.nodes[l].Status().Term
	var f ID
	for _, id := range tn.ids {
		if id != l {
			f = id
			break
		}
	}
	tn.isolate(f)
	tn.tickAll(200)
	if tn.nodes[f].Status().Term <= term {
		t.Fatal("without PreVote the isolated node should have raised its term")
	}
	tn.heal()
	tn.tickAll(50)
	if tn.nodes[l].Status().Term == term {
		t.Fatal("expected the returning node to force a new term")
	}
}

// Raft-level version of T3.13: term and vote survive a restart.
func TestRestartKeepsTermAndVote(t *testing.T) {
	tn := newNet(t, 3, nil)
	tn.electLeader()
	for _, id := range tn.ids {
		before := tn.nodes[id].Status()
		tn.restart(id)
		after := tn.nodes[id].Status()
		if after.Term != before.Term || after.Vote != before.Vote {
			t.Fatalf("node %d: term/vote %d/%d after restart, was %d/%d", id, after.Term, after.Vote, before.Term, before.Vote)
		}
		if after.Role != Follower {
			t.Fatalf("node %d restarted as %v, want Follower", id, after.Role)
		}
	}
}
