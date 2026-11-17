// Package toy has two tiny stores used to test the simulator itself before
// Raft exists (M2):
//
//   - Single: one server that applies requests in order and remembers the
//     answer to every request id, so retries and duplicated messages are
//     safe. It is correct under network faults (it has no disk, so crashes
//     would lose everything; do not run it with crash faults).
//   - PrimaryBackup: every server accepts requests, replies at once, then
//     copies the new value to the others in the background. It is wrong:
//     a failover or a partition exposes stale and lost writes. The checker
//     must catch it.
//
// The store logic here is written separately from the checker's model on
// purpose, so the two can disagree.
package toy

import (
	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/sim"
)

// item is one key's value in a toy store.
type item struct {
	exists bool
	v      int64
}

// apply runs one request against state and returns the reply.
func apply(state map[string]item, in check.Input) check.Output {
	cur := state[in.Key]
	set := func(v int64) { state[in.Key] = item{exists: true, v: v} }
	switch in.Kind {
	case check.OpGet:
		return check.Output{Found: cur.exists, Value: cur.v}
	case check.OpPut:
		set(in.Value)
		return check.Output{OK: true}
	case check.OpPutIfAbsent:
		if cur.exists {
			return check.Output{}
		}
		set(in.Value)
		return check.Output{OK: true}
	case check.OpCas:
		if !cur.exists || cur.v != in.Old {
			return check.Output{}
		}
		set(in.Value)
		return check.Output{OK: true}
	case check.OpDebit:
		if !cur.exists || cur.v < in.Value {
			return check.Output{}
		}
		set(cur.v - in.Value)
		return check.Output{OK: true, Value: cur.v - in.Value}
	case check.OpCredit:
		set(cur.v + in.Value)
		return check.Output{OK: true, Value: cur.v + in.Value}
	case check.OpDelete:
		delete(state, in.Key)
		return check.Output{OK: true}
	case check.OpDeleteIfExists:
		if !cur.exists {
			return check.Output{}
		}
		delete(state, in.Key)
		return check.Output{OK: true}
	}
	panic("toy: unknown op kind")
}

// Single is the correct one-server store.
type Single struct {
	env     sim.Env
	state   map[string]item
	answers map[uint64]check.Output // reply for every request id seen
}

// NewSingle returns a Single for any node id (only node 0 is expected).
func NewSingle(sim.NodeID) sim.Process { return &Single{} }

func (s *Single) Start(env sim.Env) {
	s.env = env
	s.state = map[string]item{}
	s.answers = map[uint64]check.Output{}
}

func (s *Single) Receive(from sim.NodeID, payload any) {
	req, ok := payload.(sim.ClientRequest)
	if !ok {
		return
	}
	out, seen := s.answers[req.ReqID]
	if !seen {
		out = apply(s.state, req.In)
		s.answers[req.ReqID] = out
	}
	s.env.Send(from, sim.ClientReply{ReqID: req.ReqID, Out: out})
}

func (s *Single) IsLeader() bool { return true }

// PrimaryBackup is the broken store.
type PrimaryBackup struct {
	env   sim.Env
	state map[string]item
}

// replicate carries one key's new value to the other servers.
type replicate struct {
	key string
	it  item
}

// NewPrimaryBackup returns a PrimaryBackup process.
func NewPrimaryBackup(sim.NodeID) sim.Process { return &PrimaryBackup{} }

func (p *PrimaryBackup) Start(env sim.Env) {
	p.env = env
	p.state = map[string]item{}
}

func (p *PrimaryBackup) Receive(from sim.NodeID, payload any) {
	switch m := payload.(type) {
	case sim.ClientRequest:
		out := apply(p.state, m.In)
		p.env.Send(from, sim.ClientReply{ReqID: m.ReqID, Out: out}) // reply first...
		if m.In.Kind.IsWrite() {
			for _, peer := range p.env.Servers() { // ...replicate later: the bug
				if peer != p.env.ID() {
					p.env.Send(peer, replicate{key: m.In.Key, it: p.state[m.In.Key]})
				}
			}
		}
	case replicate:
		if m.it.exists {
			p.state[m.key] = m.it
		} else {
			delete(p.state, m.key)
		}
	}
}

// IsLeader: node 0 is the primary that clients go to first.
func (p *PrimaryBackup) IsLeader() bool { return p.env.ID() == 0 }

// Systems maps the names used by quorum-sim to process constructors.
var Systems = map[string]func(sim.NodeID) sim.Process{
	"toy-single": NewSingle,
	"toy-pb":     NewPrimaryBackup,
}
