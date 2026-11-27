package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
)

// testNet is an in-memory cluster for Raft unit tests. Messages move in
// rounds: deliver everything sent, collect the replies, repeat. "Persisting"
// a Ready just copies it into maps, so restart tests can rebuild a node.
type testNet struct {
	t       *testing.T
	ids     []ID
	nodes   map[ID]*Raft
	cut     map[[2]ID]bool
	hs      map[ID]HardState
	logs    map[ID][]Entry
	applied map[ID][]Entry
	snaps   map[ID]Snapshot // last snapshot installed on each node
	recv    map[ID][]byte   // snapshot chunks received so far, per node
	rs      map[ID][]ReadState
	cfgFn   func(*Config)
	drop    func(Message) bool // if set, messages it returns true for are lost
	rounds  int                // delivery rounds run so far
}

func newNet(t *testing.T, n int, cfgFn func(*Config)) *testNet {
	t.Helper()
	return newNetWithLogs(t, n, cfgFn, nil)
}

// newNetWithLogs builds a cluster where node i starts from the persisted
// log logs[i] (a list of terms for indexes 1, 2, ...) and the highest term
// in it.
func newNetWithLogs(t *testing.T, n int, cfgFn func(*Config), logs map[ID][]uint64) *testNet {
	t.Helper()
	tn := &testNet{
		t: t, nodes: map[ID]*Raft{}, cut: map[[2]ID]bool{},
		hs: map[ID]HardState{}, logs: map[ID][]Entry{}, applied: map[ID][]Entry{}, snaps: map[ID]Snapshot{},
		recv: map[ID][]byte{}, rs: map[ID][]ReadState{},
		cfgFn: cfgFn,
	}
	for i := 1; i <= n; i++ {
		tn.ids = append(tn.ids, ID(i))
	}
	for _, id := range tn.ids {
		hs := HardState{Vote: None}
		var ents []Entry
		for i, term := range logs[id] {
			ents = append(ents, Entry{Index: uint64(i + 1), Term: term, Data: []byte{byte(term), byte(i)}})
			hs.Term = max(hs.Term, term)
		}
		tn.hs[id] = hs
		tn.logs[id] = ents
		tn.nodes[id] = New(tn.config(id), hs, SnapshotMeta{}, slices.Clone(ents))
	}
	return tn
}

// logTerms returns the terms of a node's log, index 1 first.
func (tn *testNet) logTerms(id ID) []uint64 {
	var out []uint64
	for i := uint64(1); ; i++ {
		e, ok := tn.nodes[id].Entry(i)
		if !ok {
			return out
		}
		out = append(out, e.Term)
	}
}

// campaign ticks one node, without delivering anything, until it starts an
// election.
func (tn *testNet) campaign(id ID) {
	tn.t.Helper()
	for i := 0; i < 1000; i++ {
		tn.nodes[id].Tick()
		if tn.nodes[id].Status().Role != Follower {
			return
		}
	}
	tn.t.Fatalf("node %d never campaigned", id)
}

// assertNoConflictingApplies fails if two nodes applied different entries
// at the same index (INV-5).
func (tn *testNet) assertNoConflictingApplies() {
	tn.t.Helper()
	seen := map[uint64]Entry{}
	for _, id := range tn.ids {
		for _, e := range tn.applied[id] {
			if prev, ok := seen[e.Index]; ok && (prev.Term != e.Term || string(prev.Data) != string(e.Data)) {
				tn.t.Fatalf("index %d applied as term %d on one node and term %d on node %d", e.Index, prev.Term, e.Term, id)
			}
			seen[e.Index] = e
		}
	}
}

func (tn *testNet) config(id ID) Config {
	c := Config{
		ID: id, Peers: slices.Clone(tn.ids),
		ElectionTicks: 10, HeartbeatTicks: 2, PreVote: true,
		Rand: rand.New(rand.NewPCG(uint64(id), 42)),
	}
	if tn.cfgFn != nil {
		tn.cfgFn(&c)
	}
	return c
}

// persist applies a Ready to the fake disk, the way the WAL replay will:
// an entry at index i replaces index i and everything after it.
func (tn *testNet) persist(id ID, rd Ready) {
	for _, p := range rd.SnapshotPieces {
		if p.Seq == 0 {
			tn.recv[id] = nil
		}
		tn.recv[id] = append(tn.recv[id], p.Data...)
	}
	if rd.Snapshot != nil {
		tn.snaps[id] = Snapshot{Meta: rd.Snapshot.Meta, Data: tn.recv[id]}
		tn.recv[id] = nil
		tn.logs[id] = nil
	}
	if rd.HardState != nil {
		tn.hs[id] = *rd.HardState
	}
	base := tn.snaps[id].Meta.Index
	for _, e := range rd.Entries {
		log := tn.logs[id]
		if pos := e.Index - base; pos <= uint64(len(log)) {
			log = log[:pos-1]
		}
		tn.logs[id] = append(log, e)
	}
}

// drain runs every pending Ready on a node and returns its messages.
func (tn *testNet) drain(id ID) []Message {
	r := tn.nodes[id]
	var msgs []Message
	for r.HasReady() {
		rd := r.Ready()
		tn.persist(id, rd)
		msgs = append(msgs, rd.Messages...)
		tn.applied[id] = append(tn.applied[id], rd.CommittedEntries...)
		tn.rs[id] = append(tn.rs[id], rd.ReadStates...)
		r.Advance(rd)
	}
	return msgs
}

// round delivers everything the nodes have queued, once. It returns false
// if nothing was queued.
func (tn *testNet) round() bool {
	var msgs []Message
	for _, id := range tn.ids {
		msgs = append(msgs, tn.drain(id)...)
	}
	if len(msgs) == 0 {
		return false
	}
	tn.rounds++
	if tn.rounds > 100000 {
		tn.t.Fatal("network never went quiet")
	}
	for _, m := range msgs {
		if tn.cut[[2]ID{m.From, m.To}] || tn.nodes[m.To] == nil || (tn.drop != nil && tn.drop(m)) {
			continue
		}
		tn.nodes[m.To].Step(m)
	}
	return true
}

// deliver moves messages in rounds until the network is quiet.
func (tn *testNet) deliver() {
	for tn.round() {
	}
}

func (tn *testNet) tick(id ID, n int) {
	for i := 0; i < n; i++ {
		tn.nodes[id].Tick()
		tn.deliver()
	}
}

func (tn *testNet) tickAll(n int) {
	for i := 0; i < n; i++ {
		for _, id := range tn.ids {
			tn.nodes[id].Tick()
		}
		tn.deliver()
	}
}

func (tn *testNet) isolate(id ID) {
	for _, o := range tn.ids {
		if o != id {
			tn.cut[[2]ID{id, o}] = true
			tn.cut[[2]ID{o, id}] = true
		}
	}
}

func (tn *testNet) heal() { tn.cut = map[[2]ID]bool{} }

// restart rebuilds a node from its persisted state, like a crash.
func (tn *testNet) restart(id ID) {
	tn.nodes[id] = New(tn.config(id), tn.hs[id], tn.snaps[id].Meta, slices.Clone(tn.logs[id]))
	tn.applied[id] = nil
}

func (tn *testNet) leaders() []ID {
	var out []ID
	for _, id := range tn.ids {
		if tn.nodes[id].Status().Role == Leader {
			out = append(out, id)
		}
	}
	return out
}

// electLeader ticks until exactly one node leads, and returns it.
func (tn *testNet) electLeader() ID {
	tn.t.Helper()
	for i := 0; i < 500; i++ {
		tn.tickAll(1)
		if ls := tn.leaders(); len(ls) == 1 {
			return ls[0]
		}
	}
	tn.t.Fatalf("no single leader after 500 ticks: %v", tn.leaders())
	return None
}
