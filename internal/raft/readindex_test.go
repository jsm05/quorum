package raft

import "testing"

// readStates delivers everything queued and returns the read states a node
// produced since the last call.
func (tn *testNet) readStates(id ID) []ReadState {
	tn.deliver()
	out := tn.rs[id]
	tn.rs[id] = nil
	return out
}

// T6.7: ReadIndex.
func TestReadIndex(t *testing.T) {
	t.Run("single node answers at once", func(t *testing.T) {
		tn := newNet(t, 1, nil)
		l := tn.electLeader()
		if err := tn.nodes[l].ReadIndex(7); err != nil {
			t.Fatal(err)
		}
		rs := tn.readStates(l)
		if len(rs) != 1 || rs[0].Ctx != 7 {
			t.Fatalf("read states %+v, want ctx 7", rs)
		}
	})

	t.Run("needs a majority to confirm leadership", func(t *testing.T) {
		tn := newNet(t, 3, nil)
		l := tn.electLeader()
		for _, id := range tn.ids {
			if id != l {
				tn.isolate(id)
			}
		}
		tn.nodes[l].ReadIndex(1)
		tn.deliver()
		if rs := tn.readStates(l); len(rs) != 0 {
			t.Fatalf("read confirmed with no follower reachable: %+v", rs)
		}
		tn.heal()
		tn.nodes[l].ReadIndex(2)
		got := tn.readStates(l)
		if len(got) != 1 || got[0].Ctx != 2 || got[0].Index != tn.nodes[l].Status().Commit {
			t.Fatalf("read states %+v, want ctx 2 at the commit index", got)
		}
	})

	t.Run("waits for the new leader's no-op to commit", func(t *testing.T) {
		tn := newNet(t, 3, nil)
		tn.campaign(1)
		for tn.nodes[1].Status().Role != Leader && tn.round() {
		}
		r := tn.nodes[1]
		if r.Status().Commit == r.Status().LastIndex {
			t.Fatal("script out of step: the no-op already committed")
		}
		noop := r.Status().LastIndex // the no-op is the last entry
		r.ReadIndex(5)
		got := tn.readStates(1)
		if len(got) != 1 || got[0].Index < noop {
			t.Fatalf("read states %+v, want one at or after the no-op at %d", got, noop)
		}
	})

	t.Run("followers refuse", func(t *testing.T) {
		tn := newNet(t, 3, nil)
		l := tn.electLeader()
		f := ID(1)
		if f == l {
			f = 2
		}
		if err := tn.nodes[f].ReadIndex(1); err != ErrNotLeader {
			t.Fatalf("follower ReadIndex: %v, want ErrNotLeader", err)
		}
	})
}

// T6.9: a leader cut off from the others steps down within one election
// timeout (CheckQuorum), so it stops taking requests it cannot serve.
func TestCheckQuorum(t *testing.T) {
	tn := newNet(t, 3, func(c *Config) { c.CheckQuorum = true })
	l := tn.electLeader()
	tn.tickAll(3)
	tn.isolate(l)
	cfg := tn.config(l)
	tn.tick(l, 2*cfg.ElectionTicks)
	if st := tn.nodes[l].Status(); st.Role == Leader {
		t.Fatalf("isolated leader still leads after %d ticks", 2*cfg.ElectionTicks)
	}
	// A healthy leader does not step down.
	tn2 := newNet(t, 3, func(c *Config) { c.CheckQuorum = true })
	l2 := tn2.electLeader()
	tn2.tickAll(100)
	if tn2.nodes[l2].Status().Role != Leader {
		t.Fatal("a healthy leader stepped down")
	}
}
