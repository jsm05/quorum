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
	cfgFn   func(*Config)
	rounds  int // delivery rounds run so far
}

func newNet(t *testing.T, n int, cfgFn func(*Config)) *testNet {
	t.Helper()
	tn := &testNet{
		t: t, nodes: map[ID]*Raft{}, cut: map[[2]ID]bool{},
		hs: map[ID]HardState{}, logs: map[ID][]Entry{}, applied: map[ID][]Entry{},
		cfgFn: cfgFn,
	}
	for i := 1; i <= n; i++ {
		tn.ids = append(tn.ids, ID(i))
	}
	for _, id := range tn.ids {
		tn.hs[id] = HardState{Vote: None}
		tn.nodes[id] = New(tn.config(id), tn.hs[id], nil)
	}
	return tn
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
	if rd.HardState != nil {
		tn.hs[id] = *rd.HardState
	}
	for _, e := range rd.Entries {
		log := tn.logs[id]
		if e.Index <= uint64(len(log)) {
			log = log[:e.Index-1]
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
		r.Advance(rd)
	}
	return msgs
}

// deliver moves messages in rounds until the network is quiet.
func (tn *testNet) deliver() {
	var msgs []Message
	for _, id := range tn.ids {
		msgs = append(msgs, tn.drain(id)...)
	}
	for len(msgs) > 0 {
		tn.rounds++
		if tn.rounds > 100000 {
			tn.t.Fatal("network never went quiet")
		}
		for _, m := range msgs {
			if tn.cut[[2]ID{m.From, m.To}] {
				continue
			}
			tn.nodes[m.To].Step(m)
		}
		msgs = nil
		for _, id := range tn.ids {
			msgs = append(msgs, tn.drain(id)...)
		}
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
	tn.nodes[id] = New(tn.config(id), tn.hs[id], slices.Clone(tn.logs[id]))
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
