package raft

import (
	"errors"
	"fmt"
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

	MaxEntriesPerMsg int // entries per AppendEntries [256]
	MaxInflight      int // entries sent but not yet acknowledged, per follower [4096]
}

// progress is the leader's view of one follower (M4).
type progress struct {
	match uint64 // highest index known to be on the follower
	next  uint64 // next index to send
}

func (r *Raft) resetProgress()    { panic("not implemented: M4") }
func (r *Raft) maybeCommit() bool { panic("not implemented: M4") }

// ErrNotLeader is returned by Propose on a node that is not the leader.
var ErrNotLeader = errors.New("raft: not the leader")

// Raft is one node's consensus state. It is not safe for use from several
// goroutines; the driver calls it from one place only.
type Raft struct {
	id      ID
	peers   []ID
	preVote bool
	rng     *rand.Rand

	// Persistent state (paper Figure 2), plus the commit index as a hint.
	term uint64
	vote ID
	log  *raftLog

	// Volatile state.
	role    Role
	lead    ID
	commit  uint64
	applied uint64
	stabled uint64 // entries up to here are durable on this node

	votes map[ID]bool // pre-vote or vote replies in the current campaign
	prs   map[ID]*progress

	electionTicks     int
	heartbeatTicks    int
	randomizedTimeout int
	electionElapsed   int
	heartbeatElapsed  int

	msgs   []Message // outbox, handed out by Ready
	prevHS HardState // last hard state handed out by Ready
}

// New returns a node restored from its persisted hard state and log. It
// starts as a follower with no known leader.
func New(cfg Config, hs HardState, entries []Entry) *Raft {
	if cfg.Rand == nil {
		panic("raft: Config.Rand is required")
	}
	r := &Raft{
		id:             cfg.ID,
		peers:          cfg.Peers,
		preVote:        cfg.PreVote,
		rng:            cfg.Rand,
		term:           hs.Term,
		vote:           hs.Vote,
		log:            newLog(entries),
		electionTicks:  cfg.ElectionTicks,
		heartbeatTicks: cfg.HeartbeatTicks,
		lead:           None,
	}
	r.stabled = r.log.lastIndex()
	r.commit = min(hs.Commit, r.stabled)
	r.prevHS = r.hardState()
	r.becomeFollower(r.term, None)
	return r
}

func (r *Raft) hardState() HardState {
	return HardState{Term: r.term, Vote: r.vote, Commit: r.commit}
}

func (r *Raft) quorum() int { return len(r.peers)/2 + 1 }

// send queues a message. From is always this node. Term defaults to the
// current term; vote replies set it explicitly.
func (r *Raft) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

// ---- Role changes ----

func (r *Raft) resetTimers() {
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	// A random timeout per node makes it unlikely that two nodes time out
	// together and split the vote (paper section 5.2).
	r.randomizedTimeout = r.electionTicks + r.rng.IntN(r.electionTicks)
}

func (r *Raft) becomeFollower(term uint64, lead ID) {
	if term > r.term {
		r.term = term
		r.vote = None
	}
	r.role = Follower
	r.lead = lead
	r.resetTimers()
}

func (r *Raft) becomePreCandidate() {
	// A pre-candidate does not touch its term or vote: if it cannot win,
	// nothing about the cluster changes (thesis 9.6).
	r.role = PreCandidate
	r.lead = None
	r.votes = map[ID]bool{}
	r.resetTimers()
}

func (r *Raft) becomeCandidate() {
	r.term++
	r.vote = r.id
	r.role = Candidate
	r.lead = None
	r.votes = map[ID]bool{}
	r.resetTimers()
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.lead = r.id
	r.resetTimers()
	r.bcastHeartbeat()
}

// ---- Time ----

// Tick advances logical time by one tick.
func (r *Raft) Tick() {
	if r.role == Leader {
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTicks {
			r.heartbeatElapsed = 0
			r.bcastHeartbeat()
		}
		return
	}
	r.electionElapsed++
	if r.electionElapsed >= r.randomizedTimeout {
		r.campaign()
	}
}

// inLease reports whether this node has heard from a leader within the
// minimum election timeout. While it has, it ignores vote requests from
// higher terms, so a node that was cut off cannot depose a healthy leader
// (thesis 4.2.3).
func (r *Raft) inLease() bool {
	if r.role == Leader {
		return true
	}
	return r.lead != None && r.electionElapsed < r.electionTicks
}

// campaign starts a pre-vote (if enabled) or a real election. With PreVote
// on, a timeout always starts a fresh pre-vote, even for a node that is
// already a pre-candidate: only winning a pre-vote leads to a real election
// (see tally).
func (r *Raft) campaign() {
	if r.preVote {
		r.becomePreCandidate()
		r.requestVotes(MsgPreVote, r.term+1)
	} else {
		r.becomeCandidate()
		r.requestVotes(MsgVote, r.term)
	}
}

func (r *Raft) requestVotes(t MsgType, term uint64) {
	r.votes[r.id] = true // a node always votes for itself
	if r.tally() {
		return // single-node cluster: already won
	}
	for _, p := range r.peers {
		if p != r.id {
			r.send(Message{Type: t, To: p, Term: term, Index: r.log.lastIndex(), LogTerm: r.log.lastTerm()})
		}
	}
}

// tally counts replies and acts if the campaign is decided. It returns true
// if it changed role.
func (r *Raft) tally() bool {
	granted, rejected := 0, 0
	for _, p := range r.peers {
		v, ok := r.votes[p]
		switch {
		case !ok:
		case v:
			granted++
		default:
			rejected++
		}
	}
	switch {
	case granted >= r.quorum():
		if r.role == PreCandidate {
			r.becomeCandidate() // the pre-vote says we would win: run for real
			r.requestVotes(MsgVote, r.term)
		} else {
			r.becomeLeader()
		}
		return true
	case rejected >= r.quorum():
		r.becomeFollower(r.term, None)
		return true
	}
	return false
}

// ---- Messages ----

// Step handles one message from a peer.
func (r *Raft) Step(m Message) {
	switch {
	case m.Term > r.term:
		isVoteReq := m.Type == MsgVote || m.Type == MsgPreVote
		if isVoteReq && r.inLease() {
			return // thesis 4.2.3: do not even update the term
		}
		switch {
		case m.Type == MsgPreVote:
			// Pre-votes are about a future term; ours does not change.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// A granted pre-vote carries the term we would run in.
		default:
			lead := None
			if m.Type == MsgApp {
				lead = m.From
			}
			r.becomeFollower(m.Term, lead)
		}
	case m.Term < r.term:
		// A message from the past. Reply with our term where that helps the
		// sender catch up (an old leader, or a stale candidate); drop the rest.
		switch m.Type {
		case MsgApp:
			r.send(Message{Type: MsgAppResp, To: m.From, Reject: true})
		case MsgPreVote:
			r.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		case MsgVote:
			r.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote, MsgVote:
		r.handleVoteRequest(m)
	case MsgPreVoteResp:
		if r.role == PreCandidate {
			r.votes[m.From] = !m.Reject
			r.tally()
		}
	case MsgVoteResp:
		if r.role == Candidate {
			r.votes[m.From] = !m.Reject
			r.tally()
		}
	case MsgApp:
		if r.role != Follower {
			r.becomeFollower(m.Term, m.From) // a leader exists for our term
		}
		r.lead = m.From
		r.electionElapsed = 0
		r.handleAppend(m)
	case MsgAppResp:
		if r.role == Leader {
			r.handleAppendResponse(m)
		}
	}
}

// handleVoteRequest decides a vote or pre-vote (paper section 5.2 and 5.4.1,
// thesis 9.6).
func (r *Raft) handleVoteRequest(m Message) {
	respType := MsgVoteResp
	if m.Type == MsgPreVote {
		respType = MsgPreVoteResp
	}
	canVote := r.vote == m.From || // repeat of a vote we already gave
		(r.vote == None && r.lead == None) || // free to vote in this term
		(m.Type == MsgPreVote && m.Term > r.term) // pre-vote for a later term
	if canVote && r.log.isUpToDate(m.Index, m.LogTerm) {
		r.send(Message{Type: respType, To: m.From, Term: m.Term})
		if m.Type == MsgVote {
			r.vote = m.From
			r.electionElapsed = 0
		}
		return
	}
	r.send(Message{Type: respType, To: m.From, Reject: true})
}

// bcastHeartbeat sends an empty AppendEntries to every follower.
func (r *Raft) bcastHeartbeat() {
	for _, p := range r.peers {
		if p != r.id {
			r.send(Message{Type: MsgApp, To: p, Index: r.log.lastIndex(), LogTerm: r.log.lastTerm(), Commit: r.commit})
		}
	}
}

// handleAppend handles AppendEntries from the current leader. M3 only sees
// heartbeats; log replication arrives in M4.
func (r *Raft) handleAppend(m Message) {
	r.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index})
}

func (r *Raft) handleAppendResponse(m Message) {}

// Propose appends a client command. Only the leader accepts it.
func (r *Raft) Propose(data []byte) error {
	if r.role != Leader {
		return ErrNotLeader
	}
	return errors.New("raft: replication arrives in M4")
}

// ---- Ready and Advance ----

// HasReady reports whether Ready would return anything.
func (r *Raft) HasReady() bool {
	return len(r.msgs) > 0 || r.hardState() != r.prevHS ||
		r.log.lastIndex() > r.stabled || min(r.commit, r.stabled) > r.applied
}

// Ready returns the work to do. The caller must persist HardState and
// Entries before sending Messages, then call Advance.
func (r *Raft) Ready() Ready {
	rd := Ready{Messages: r.msgs}
	r.msgs = nil
	if hs := r.hardState(); hs != r.prevHS {
		rd.HardState = &hs
	}
	rd.Entries = clone(r.log.slice(r.stabled+1, r.log.lastIndex()+1))
	rd.CommittedEntries = clone(r.log.slice(r.applied+1, min(r.commit, r.stabled)+1))
	return rd
}

// Advance tells Raft that a Ready was persisted, sent and applied.
func (r *Raft) Advance(rd Ready) {
	if rd.HardState != nil {
		r.prevHS = *rd.HardState
	}
	// Mark entries durable, but only as far as they still match the log: a
	// newer leader may have replaced some of them meanwhile.
	for i := len(rd.Entries) - 1; i >= 0; i-- {
		e := rd.Entries[i]
		if e.Index <= r.log.lastIndex() && r.log.term(e.Index) == e.Term {
			r.stabled = max(r.stabled, e.Index)
			break
		}
	}
	if n := len(rd.CommittedEntries); n > 0 {
		r.applied = rd.CommittedEntries[n-1].Index
	}
}

func clone(es []Entry) []Entry {
	if len(es) == 0 {
		return nil
	}
	return append([]Entry(nil), es...)
}

// ---- Read-only views ----

// Status returns a snapshot of this node's state.
func (r *Raft) Status() Status {
	st := Status{
		ID: r.id, Role: r.role, Term: r.term, Vote: r.vote, Lead: r.lead,
		Commit: r.commit, Applied: r.applied, LastIndex: r.log.lastIndex(),
		LastTerm: r.log.lastTerm(), Stabled: r.stabled,
	}
	if r.role == Leader {
		st.SelfMatch = r.stabled
	}
	return st
}

// Entry returns the log entry at index i.
func (r *Raft) Entry(i uint64) (Entry, bool) {
	if i == 0 || i > r.log.lastIndex() {
		return Entry{}, false
	}
	return r.log.entries[i], true
}

func (r *Raft) String() string {
	return fmt.Sprintf("raft{id=%d %v term=%d lead=%d}", r.id, r.role, r.term, r.lead)
}
