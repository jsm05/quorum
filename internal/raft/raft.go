package raft

import (
	"errors"
	"math/rand/v2"
)

// Config sets up one Raft node.
type Config struct {
	ID             ID
	Peers          []ID // every member, including ID
	ElectionTicks  int  // minimum election timeout; the real one is random in [E, 2E)
	HeartbeatTicks int
	PreVote        bool
	Rand           *rand.Rand // seeded by the caller
}

// ErrNotLeader is returned by Propose on a node that is not the leader.
var ErrNotLeader = errors.New("raft: not the leader")

// Raft is one node's consensus state.
type Raft struct{}

// New returns a node restored from its persisted hard state and log.
func New(cfg Config, hs HardState, entries []Entry) *Raft { panic("not implemented") }

func (r *Raft) Tick()                        { panic("not implemented") }
func (r *Raft) Step(m Message)               { panic("not implemented") }
func (r *Raft) Propose(data []byte) error    { panic("not implemented") }
func (r *Raft) HasReady() bool               { panic("not implemented") }
func (r *Raft) Ready() Ready                 { panic("not implemented") }
func (r *Raft) Advance(rd Ready)             { panic("not implemented") }
func (r *Raft) Status() Status               { panic("not implemented") }
func (r *Raft) Entry(i uint64) (Entry, bool) { panic("not implemented") }
