package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/jsm05/quorum/internal/bugs"
)

// Config sets up one Raft node.
type Config struct {
	ID             ID
	Peers          []ID // every member, including ID
	ElectionTicks  int  // minimum election timeout; the real one is random in [E, 2E)
	HeartbeatTicks int
	PreVote        bool
	CheckQuorum    bool       // a leader that cannot hear a majority for an election timeout steps down
	Rand           *rand.Rand // seeded by the caller

	MaxEntriesPerMsg int // entries per AppendEntries [256]
	MaxInflight      int // entries sent but not yet acknowledged, per follower [4096]
	SnapshotChunk    int // bytes per InstallSnapshot message [64 KiB]
	SnapshotWindow   int // chunks sent but not yet acknowledged, per follower [8]
}

// progress is the leader's view of one follower.
//
// A follower starts in probe: the leader sends one AppendEntries at a time
// and backs off on each rejection until it finds where their logs agree.
// After the first success it moves to replicate: the leader streams entries
// without waiting, up to MaxInflight entries ahead of what was acknowledged.
type progress struct {
	match      uint64 // highest index known to be on the follower
	next       uint64 // next index to send
	state      progressState
	probeSent  bool   // probe: a message is out, wait for the reply or a heartbeat
	stallMatch uint64 // replicate: match at the last heartbeat, to spot lost messages
	sentCommit uint64 // highest commit index this follower has been told it can use
	snapIndex  uint64 // snapshot: which snapshot is being sent

	// Snapshot transfer (M15): chunks come from stream; win holds the ones
	// sent and not yet acknowledged, the first being chunk sbase. snext is
	// the next chunk to take from the stream, sdone that the stream ended.
	stream    SnapshotStream
	streamID  uint64
	win       [][]byte
	sbase     uint64
	snext     uint64
	sdone     bool
	sprogress bool   // a chunk was acknowledged since the last heartbeat
	goBack    uint64 // 1 + the chunk last resent after a rejection, to resend once per gap
}

type progressState uint8

const (
	probe progressState = iota
	replicate
	sendingSnapshot // the entries it needs are compacted: send the snapshot in chunks
)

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

	votes map[ID]bool      // pre-vote or vote replies in the current campaign
	prs   map[ID]*progress // leader only

	maxEntries  int
	maxInflight int
	chunkSize   int
	window      int

	checkQuorum  bool
	active       map[ID]bool         // leader: peers heard from since the last quorum check
	reads        map[uint64]*readReq // leader: ReadIndex rounds waiting for acks
	pendingReads []uint64            // leader: reads waiting for its first commit in this term
	readStates   []ReadState         // confirmed reads, handed out by Ready

	snap      *Snapshot       // latest local snapshot, sent to followers that fell behind it
	streams   uint64          // leader: transfers started in this term
	recv      *recvSnap       // follower: the snapshot being received
	pieces    []SnapshotPiece // follower: received chunks for the driver
	toInstall *Snapshot       // follower: a complete snapshot for the driver to install

	electionTicks     int
	heartbeatTicks    int
	randomizedTimeout int
	electionElapsed   int
	heartbeatElapsed  int

	msgs   []Message // outbox, handed out by Ready
	prevHS HardState // last hard state handed out by Ready
}

// readReq is one ReadIndex round: the commit index when the read arrived,
// and who has confirmed this node still leads.
type readReq struct {
	index uint64
	acks  map[ID]bool
}

// recvSnap is a snapshot being received chunk by chunk. The chunks
// themselves go to the driver as they arrive; only the position is kept.
type recvSnap struct {
	meta   SnapshotMeta
	stream uint64 // the transfer, as the leader named it
	next   uint64 // next chunk wanted
}

// New returns a node restored from its persisted hard state, the snapshot
// its state machine was restored from (zero if none), and the log entries
// after that snapshot. It starts as a follower with no known leader.
func New(cfg Config, hs HardState, snap SnapshotMeta, entries []Entry) *Raft {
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
		log:            newLog(snap.Index, snap.Term, entries),
		electionTicks:  cfg.ElectionTicks,
		heartbeatTicks: cfg.HeartbeatTicks,
		lead:           None,
		maxEntries:     cfg.MaxEntriesPerMsg,
		maxInflight:    cfg.MaxInflight,
		chunkSize:      cfg.SnapshotChunk,
		window:         cfg.SnapshotWindow,
		checkQuorum:    cfg.CheckQuorum,
	}
	if r.window <= 0 {
		r.window = 8
	}
	if r.chunkSize <= 0 {
		r.chunkSize = 64 << 10
	}
	if r.maxEntries <= 0 {
		r.maxEntries = 256
	}
	if r.maxInflight <= 0 {
		r.maxInflight = 4096
	}
	r.stabled = r.log.lastIndex()
	r.commit = max(min(hs.Commit, r.stabled), snap.Index)
	r.applied = snap.Index // the driver restored the state machine to here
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

// dropReads forgets reads in progress: only a leader can confirm them. The
// driver fails their waiters and the clients retry elsewhere.
func (r *Raft) dropReads() {
	r.reads = nil
	r.pendingReads = nil
}

func (r *Raft) becomeFollower(term uint64, lead ID) {
	r.dropReads()
	r.closeStreams()
	if term > r.term {
		r.term = term
		r.vote = None
	}
	r.role = Follower
	r.lead = lead
	r.resetTimers()
}

func (r *Raft) becomePreCandidate() {
	r.closeStreams()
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
	r.streams = 0
	r.lead = r.id
	r.resetTimers()
	r.resetProgress()
	r.active = map[ID]bool{}
	r.reads = map[uint64]*readReq{}
	// Paper section 8: a new leader commits a no-op in its own term. Until
	// it does, it cannot tell which earlier entries are committed (Figure
	// 8), and it must not serve reads.
	r.appendLocal(Entry{Type: EntryNoOp})
	r.bcastAppend()
}

func (r *Raft) resetProgress() {
	r.closeStreams()
	r.prs = map[ID]*progress{}
	for _, p := range r.peers {
		r.prs[p] = &progress{next: r.log.lastIndex() + 1}
	}
}

// appendLocal adds entries to the leader's own log in the current term.
// They count towards a quorum only once durable (see maybeCommit).
func (r *Raft) appendLocal(es ...Entry) {
	for _, e := range es {
		e.Index = r.log.lastIndex() + 1
		e.Term = r.term
		r.log.append(e)
	}
}

// ---- Time ----

// Tick advances logical time by one tick.
func (r *Raft) Tick() {
	if r.role == Leader {
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTicks {
			r.heartbeatElapsed = 0
			r.heartbeat()
		}
		r.electionElapsed++
		if r.electionElapsed >= r.electionTicks {
			r.electionElapsed = 0
			if r.checkQuorum && !r.quorumActive() {
				// Cut off from a majority: stop accepting work it cannot
				// commit, and let clients find the real leader.
				r.becomeFollower(r.term, None)
				return
			}
			r.active = map[ID]bool{}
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
// quorumActive reports whether the leader heard from a majority (itself
// included) since the last check.
func (r *Raft) quorumActive() bool {
	n := 1
	for _, p := range r.peers {
		if p != r.id && r.active[p] {
			n++
		}
	}
	return n >= r.quorum()
}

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
			if m.Type == MsgApp || m.Type == MsgSnap {
				lead = m.From
			}
			r.becomeFollower(m.Term, lead)
		}
	case m.Term < r.term:
		// A message from the past. Reply with our term where that helps the
		// sender catch up (an old leader, or a stale candidate); drop the rest.
		switch m.Type {
		case MsgApp, MsgSnap:
			r.send(Message{Type: MsgAppResp, To: m.From, Reject: true})
		case MsgPreVote:
			r.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		case MsgVote:
			r.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		}
		return
	}

	if r.role == Leader && m.Term == r.term {
		r.active[m.From] = true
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
	case MsgApp, MsgSnap:
		if r.role != Follower {
			r.becomeFollower(m.Term, m.From) // a leader exists for our term
		}
		r.lead = m.From
		r.electionElapsed = 0
		if m.Type == MsgApp {
			r.handleAppend(m)
		} else {
			r.handleSnapshot(m)
		}
	case MsgAppResp:
		if r.role == Leader {
			r.handleAppendResponse(m)
		}
	case MsgSnapResp:
		if r.role == Leader {
			r.handleSnapResponse(m)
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
	upToDate := r.log.isUpToDate(m.Index, m.LogTerm) || bugs.On(bugs.B07) // B07: skip the check
	if canVote && upToDate {
		r.send(Message{Type: respType, To: m.From, Term: m.Term})
		if m.Type == MsgVote {
			r.vote = m.From
			r.electionElapsed = 0
		}
		return
	}
	r.send(Message{Type: respType, To: m.From, Reject: true})
}

// ---- Replication: leader side ----

// bcastAppend sends whatever each follower is missing.
func (r *Raft) bcastAppend() {
	for _, p := range r.peers {
		if p != r.id {
			r.sendAppends(p)
		}
	}
}

// sendAppends sends AppendEntries to one follower, as its state allows.
func (r *Raft) sendAppends(to ID) {
	pr := r.prs[to]
	switch pr.state {
	case probe:
		if !pr.probeSent {
			r.sendAppend(to, pr)
			if pr.state == probe {
				pr.probeSent = true
			}
		}
	case replicate:
		for pr.state == replicate && pr.next <= r.log.lastIndex() && pr.next-pr.match-1 < uint64(r.maxInflight) {
			r.sendAppend(to, pr)
		}
	case sendingSnapshot:
		// Chunks move on replies and heartbeats.
	}
}

// sendAppend sends one AppendEntries starting at pr.next.
func (r *Raft) sendAppend(to ID, pr *progress) {
	if pr.next <= r.log.offset {
		r.startSnapshot(to, pr) // what it needs is compacted away
		return
	}
	prev := pr.next - 1
	hi := min(r.log.lastIndex()+1, pr.next+uint64(r.maxEntries))
	r.send(Message{
		Type: MsgApp, To: to, Index: prev, LogTerm: r.log.term(prev),
		// A copy: the message may sit in the network while our log changes.
		Entries: clone(r.log.slice(pr.next, hi)),
		Commit:  r.commit,
	})
	pr.sentCommit = max(pr.sentCommit, min(r.commit, hi-1))
	if pr.state == replicate {
		pr.next = hi // optimistic: assume it arrives
	}
}

// sendCommit sends an empty AppendEntries anchored at what the follower is
// known to have, carrying the leader's commit index. It doubles as the
// heartbeat.
func (r *Raft) sendCommit(to ID, pr *progress) {
	anchor := max(pr.match, r.log.offset) // below offset the term is unknown
	r.send(Message{Type: MsgApp, To: to, Index: anchor, LogTerm: r.log.term(anchor), Commit: r.commit})
	// The follower can only use the commit index up to the anchor.
	pr.sentCommit = max(pr.sentCommit, min(r.commit, anchor))
}

// ---- Snapshots: leader side ----
//
// A transfer streams chunks from a SnapshotStream, up to window chunks
// ahead of what the follower acknowledged, and keeps the unacknowledged
// ones to resend. It sticks to the snapshot it started with even if the
// driver takes newer ones meanwhile, and the driver keeps the log from
// that snapshot's index on (SnapshotFloor), so the follower can continue
// from the log once it has installed it.

func (r *Raft) startSnapshot(to ID, pr *progress) {
	if r.snap == nil {
		panic("raft: log compacted without a snapshot to send")
	}
	r.closeStream(pr)
	if r.snap.Open != nil {
		pr.stream = r.snap.Open()
	} else {
		pr.stream = &byteStream{meta: r.snap.Meta, data: r.snap.Data}
	}
	pr.state = sendingSnapshot
	pr.snapIndex = pr.stream.Meta().Index
	// A new name for every transfer, unique across leaders (one leader per
	// term): a follower part-way through an older transfer of the same
	// snapshot must start over, not continue from where that one was.
	r.streams++
	pr.streamID = r.term<<20 | r.streams&(1<<20-1)
	pr.win, pr.sbase, pr.snext, pr.sdone = nil, 0, 0, false
	pr.sprogress, pr.goBack = true, 0
	r.fillWindow(to, pr)
}

// fillWindow takes chunks from the stream and sends them until window
// chunks are unacknowledged or the stream has ended.
func (r *Raft) fillWindow(to ID, pr *progress) {
	for len(pr.win) < r.window && !pr.sdone {
		data, last := pr.stream.Next(r.chunkSize)
		if data == nil && !last {
			break // the stream failed; the driver stops the node
		}
		pr.win = append(pr.win, data)
		pr.sdone = last
		r.sendChunk(to, pr, pr.snext, data, last)
		pr.snext++
	}
}

// resendWindow sends every unacknowledged chunk again.
func (r *Raft) resendWindow(to ID, pr *progress) {
	for i, data := range pr.win {
		seq := pr.sbase + uint64(i)
		r.sendChunk(to, pr, seq, data, pr.sdone && seq == pr.snext-1)
	}
}

func (r *Raft) sendChunk(to ID, pr *progress, seq uint64, data []byte, last bool) {
	m := pr.stream.Meta()
	r.send(Message{Type: MsgSnap, To: to, Snapshot: &SnapshotChunk{
		Index: m.Index, Term: m.Term, Stream: pr.streamID, Seq: seq, Last: last, Data: data,
	}})
}

func (r *Raft) closeStream(pr *progress) {
	if pr.stream != nil {
		pr.stream.Close()
		pr.stream, pr.win = nil, nil
	}
}

// closeStreams ends every transfer, in peer order (closing can delete
// files, and the simulator needs the same order every run).
func (r *Raft) closeStreams() {
	for _, p := range r.peers {
		if pr := r.prs[p]; pr != nil {
			r.closeStream(pr)
		}
	}
}

func (r *Raft) handleSnapResponse(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	if m.Index > 0 && m.Commit >= m.Index {
		// Installed (or it already had everything up to there).
		r.closeStream(pr)
		pr.match = max(pr.match, m.Index)
		pr.next = pr.match + 1
		pr.state = probe
		pr.probeSent = false
		r.maybeCommit()
		r.sendAppends(m.From)
		return
	}
	if pr.state != sendingSnapshot || m.Index != pr.snapIndex || m.Context != pr.streamID {
		return // about a transfer we are no longer doing
	}
	want := m.RejectHint
	if want < pr.sbase {
		if m.Reject && want == 0 {
			// It has nothing of this transfer (it restarted): start again,
			// from a fresh stream.
			r.startSnapshot(m.From, pr)
		}
		return // otherwise a late reply, overtaken by a newer one
	}
	if want > pr.snext {
		return // cannot happen: it acknowledged a chunk we never sent
	}
	if n := want - pr.sbase; n > 0 {
		pr.win = pr.win[n:]
		pr.sbase = want
		pr.sprogress = true
	}
	if m.Reject && pr.goBack != want+1 {
		// A chunk before this one's successor went missing: go back to the
		// first one it wants, once per gap (the other chunks in flight will
		// be rejected too).
		pr.goBack = want + 1
		r.resendWindow(m.From, pr)
	}
	r.fillWindow(m.From, pr)
}

// SnapshotFloor returns the lowest snapshot index being sent to any
// follower, or 0 if none is. The driver must not cut the log past it: the
// follower continues from the log after that index once installed.
func (r *Raft) SnapshotFloor() uint64 {
	if r.role != Leader {
		return 0
	}
	var floor uint64
	for _, p := range r.peers {
		pr := r.prs[p]
		if pr != nil && pr.state == sendingSnapshot && (floor == 0 || pr.snapIndex < floor) {
			floor = pr.snapIndex
		}
	}
	return floor
}

// SetSnapshot records the latest local snapshot. The leader sends it to
// followers whose next entry has been compacted away.
func (r *Raft) SetSnapshot(s Snapshot) { r.snap = &s }

// Compact drops log entries up to and including index, which must already
// be applied and covered by a snapshot given to SetSnapshot.
func (r *Raft) Compact(index uint64) {
	if index > r.applied {
		panic(fmt.Sprintf("raft: compacting to %d past applied %d", index, r.applied))
	}
	if r.snap == nil || index > r.snap.Meta.Index {
		panic("raft: compacting past the latest snapshot")
	}
	r.log.compact(index)
}

// ---- Snapshots: follower side ----

// handleSnapshot passes snapshot chunks to the driver in order and says
// which chunk it wants next. Out-of-order or duplicate chunks are answered
// with a rejection naming the chunk it actually wants.
func (r *Raft) handleSnapshot(m Message) {
	ch := m.Snapshot
	resp := Message{Type: MsgSnapResp, To: m.From, Index: ch.Index, Context: ch.Stream}
	if ch.Index <= r.commit {
		resp.Commit = r.commit // already have everything it covers
		r.send(resp)
		return
	}
	if r.recv == nil || r.recv.stream != ch.Stream {
		if ch.Seq != 0 {
			resp.Reject, resp.RejectHint, resp.Commit = true, 0, r.commit
			r.send(resp)
			return
		}
		r.recv = &recvSnap{meta: SnapshotMeta{Index: ch.Index, Term: ch.Term}, stream: ch.Stream}
	}
	if ch.Seq != r.recv.next {
		resp.Reject, resp.RejectHint, resp.Commit = true, r.recv.next, r.commit
		r.send(resp)
		return
	}
	r.pieces = append(r.pieces, SnapshotPiece{Meta: r.recv.meta, Seq: ch.Seq, Data: ch.Data, Last: ch.Last})
	r.recv.next++
	if !ch.Last {
		resp.RejectHint, resp.Commit = r.recv.next, r.commit
		r.send(resp)
		return
	}
	// Complete. Everything the snapshot covers is committed. If the log
	// already has the snapshot's last entry, the entries after it are kept
	// (paper Figure 13, step 6): this follower may have acknowledged them
	// while the transfer was in flight, and the leader counts them. Otherwise
	// the log is replaced and the leader resends whatever comes after.
	meta := r.recv.meta
	r.recv = nil
	if meta.Index > r.log.offset && r.log.term(meta.Index) == meta.Term {
		r.log.compact(meta.Index)
		r.stabled = max(r.stabled, meta.Index)
	} else {
		r.log.reset(meta.Index, meta.Term)
		r.stabled = meta.Index
	}
	r.commit, r.applied = meta.Index, meta.Index
	r.toInstall = &Snapshot{Meta: meta}
	resp.Commit = r.commit
	r.send(resp) // goes out after the driver has installed the snapshot
}

// heartbeat runs every HeartbeatTicks on the leader.
func (r *Raft) heartbeat() {
	for _, p := range r.peers {
		if p == r.id {
			continue
		}
		pr := r.prs[p]
		if pr.state == replicate {
			// No progress since the last heartbeat with messages still out:
			// assume they were lost and resend from the last known match.
			if pr.match == pr.stallMatch && pr.next > pr.match+1 {
				pr.next = pr.match + 1
			}
			pr.stallMatch = pr.match
			r.sendCommit(p, pr)
		} else if pr.state == sendingSnapshot {
			// No acknowledgement since the last heartbeat: assume the
			// window was lost and resend it. One copy, not a new transfer.
			if !pr.sprogress {
				pr.goBack = 0
				r.resendWindow(p, pr)
			}
			pr.sprogress = false
			continue
		} else {
			pr.probeSent = false // allow another probe
		}
		r.sendAppends(p)
	}
}

func (r *Raft) handleAppendResponse(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	if m.Context != 0 {
		// Any reply in our term, accept or reject, confirms we still lead.
		r.ackRead(m.From, m.Context)
	}
	if m.Reject {
		if m.Index <= pr.match {
			return // stale: we already know they have more than this
		}
		if pr.state == sendingSnapshot {
			return // late replies to earlier probes: the transfer answers them
		}
		// Thesis 5.3: jump back a whole term at a time, not one entry.
		next := m.RejectHint
		if m.LogTerm > 0 {
			if idx := r.log.lastIndexOfTerm(m.LogTerm); idx > 0 {
				next = idx + 1
			}
		}
		pr.next = max(min(next, m.Index), pr.match+1)
		pr.state = probe
		pr.probeSent = false
		r.sendAppends(m.From)
		return
	}
	if m.Index > pr.match {
		pr.match = m.Index
		if !r.maybeCommit() && min(r.commit, pr.match) > pr.sentCommit {
			// This follower just caught up past a commit index it has not
			// been able to use yet: tell it now.
			r.sendCommit(m.From, pr)
		}
	}
	pr.next = max(pr.next, m.Index+1)
	if pr.state == probe {
		pr.state = replicate
		pr.probeSent = false
	}
	r.sendAppends(m.From)
}

// maybeCommit advances the commit index to the highest index on a majority,
// if that entry is from the current term (paper section 5.4.2: an entry from
// an earlier term is never committed by counting replicas; Figure 8 shows
// why).
func (r *Raft) maybeCommit() bool {
	matches := make([]uint64, 0, len(r.peers))
	for _, p := range r.peers {
		if p == r.id {
			matches = append(matches, r.stabled) // INV-8: only what is durable here
		} else {
			matches = append(matches, r.prs[p].match)
		}
	}
	slices.Sort(matches)
	slices.Reverse(matches)
	n := matches[r.quorum()-1]
	if n <= r.commit {
		return false
	}
	if r.log.term(n) != r.term && !bugs.On(bugs.B04) { // B04: commit by counting alone
		return false
	}
	r.commit = n
	for _, p := range r.peers {
		if p != r.id {
			r.sendCommit(p, r.prs[p]) // tell followers now rather than at the next heartbeat
		}
	}
	if len(r.pendingReads) > 0 && r.log.term(r.commit) == r.term {
		pending := r.pendingReads
		r.pendingReads = nil
		for _, ctx := range pending {
			r.startRead(ctx)
		}
	}
	return true
}

// ---- Linearizable reads (thesis 6.4) ----

// ReadIndex asks for a point at which a read may be served without going
// through the log. Once a majority confirms this node still leads, a
// ReadState{ctx, index} comes out in Ready; the driver serves the read
// after applying up to index.
//
// A new leader does not know the latest commit index until it commits an
// entry of its own term (its no-op), so reads wait for that first.
func (r *Raft) ReadIndex(ctx uint64) error {
	if r.role != Leader {
		return ErrNotLeader
	}
	if r.log.term(r.commit) != r.term && !bugs.On(bugs.B12) { // B12: serve before the no-op commits
		r.pendingReads = append(r.pendingReads, ctx)
		return nil
	}
	r.startRead(ctx)
	return nil
}

func (r *Raft) startRead(ctx uint64) {
	if len(r.peers) == 1 {
		r.readStates = append(r.readStates, ReadState{Ctx: ctx, Index: r.commit})
		return
	}
	r.reads[ctx] = &readReq{index: r.commit, acks: map[ID]bool{r.id: true}}
	for _, p := range r.peers {
		if p != r.id {
			pr := r.prs[p]
			anchor := max(pr.match, r.log.offset)
			r.send(Message{Type: MsgApp, To: p, Index: anchor, LogTerm: r.log.term(anchor), Commit: r.commit, Context: ctx})
		}
	}
}

func (r *Raft) ackRead(from ID, ctx uint64) {
	rr := r.reads[ctx]
	if rr == nil {
		return
	}
	rr.acks[from] = true
	if len(rr.acks) >= r.quorum() {
		delete(r.reads, ctx)
		r.readStates = append(r.readStates, ReadState{Ctx: ctx, Index: rr.index})
	}
}

// Propose appends a client command and returns the index and term it got.
// Only the leader accepts it. The command is committed if and when an entry
// with that index and term is applied; if a different entry ends up at that
// index, the proposal was lost and the client must retry.
func (r *Raft) Propose(data []byte) (index, term uint64, err error) {
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	r.appendLocal(Entry{Type: EntryNormal, Data: slices.Clone(data)})
	r.bcastAppend()
	return r.log.lastIndex(), r.term, nil
}

// ---- Replication: follower side ----

// handleAppend handles AppendEntries from the current leader (paper
// Figure 2, AppendEntries receiver rules).
func (r *Raft) handleAppend(m Message) {
	if m.Index < r.commit {
		// Everything up to our commit index already matches the leader.
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.commit, Context: m.Context})
		return
	}
	if m.Index > r.log.lastIndex() || r.log.term(m.Index) != m.LogTerm {
		// Our logs differ at m.Index. Tell the leader where our log
		// conflicts, so it can skip back a whole term.
		hint, hintTerm := r.log.lastIndex()+1, uint64(0)
		if m.Index <= r.log.lastIndex() {
			hintTerm = r.log.term(m.Index)
			hint = max(r.log.firstIndexOfRun(m.Index), r.commit+1)
		}
		r.send(Message{Type: MsgAppResp, To: m.From, Reject: true, Index: m.Index, RejectHint: hint, LogTerm: hintTerm, Context: m.Context})
		return
	}
	r.appendEntries(m.Entries)
	lastNew := m.Index + uint64(len(m.Entries))
	// Only trust the leader's commit index up to what we have just checked
	// matches its log.
	if c := min(m.Commit, lastNew); c > r.commit {
		r.commit = c
	}
	r.send(Message{Type: MsgAppResp, To: m.From, Index: lastNew, Context: m.Context})
}

// appendEntries adds entries from the leader, skipping the ones we already
// have and cutting our log at the first conflict.
func (r *Raft) appendEntries(ents []Entry) {
	for i, e := range ents {
		if e.Index <= r.log.lastIndex() && r.log.term(e.Index) == e.Term {
			continue // already have it (a duplicate or late message)
		}
		if e.Index <= r.log.lastIndex() {
			if e.Index <= r.commit {
				panic(fmt.Sprintf("raft: invariant broken: node %d would truncate committed entry %d (commit %d)", r.id, e.Index, r.commit))
			}
			if r.role == Leader {
				panic(fmt.Sprintf("INV-2: leader %d would overwrite its own entry %d", r.id, e.Index))
			}
			r.stabled = min(r.stabled, e.Index-1)
			if bugs.On(bugs.B08) {
				// B08: overwrite the conflicting entries but keep any tail.
				for _, ne := range ents[i:] {
					if ne.Index <= r.log.lastIndex() {
						r.log.set(ne)
					} else {
						r.log.append(ne)
					}
				}
				return
			}
			r.log.truncate(e.Index)
		}
		r.log.append(ents[i:]...)
		return
	}
}

// ---- Ready and Advance ----

// HasReady reports whether Ready would return anything.
func (r *Raft) HasReady() bool {
	return r.toInstall != nil || len(r.pieces) > 0 || len(r.msgs) > 0 || len(r.readStates) > 0 || r.hardState() != r.prevHS ||
		r.log.lastIndex() > r.stabled || min(r.commit, r.stabled) > r.applied
}

// Ready returns the work to do. The caller must persist HardState and
// Entries before sending Messages, then call Advance.
func (r *Raft) Ready() Ready {
	rd := Ready{SnapshotPieces: r.pieces, Messages: r.msgs, Snapshot: r.toInstall, ReadStates: r.readStates}
	r.pieces = nil
	r.msgs = nil
	r.readStates = nil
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
	if rd.Snapshot != nil && r.toInstall == rd.Snapshot {
		r.toInstall = nil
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
	if r.role == Leader {
		r.maybeCommit() // our own entries just became durable and count now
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
		LastTerm: r.log.lastTerm(), Stabled: r.stabled, SnapIndex: r.log.offset,
	}
	if r.role == Leader {
		st.SelfMatch = r.stabled
	}
	return st
}

// Entry returns the log entry at index i.
func (r *Raft) Entry(i uint64) (Entry, bool) {
	if i <= r.log.offset || i > r.log.lastIndex() {
		return Entry{}, false
	}
	return r.log.entries[i-r.log.offset], true
}

func (r *Raft) String() string {
	return fmt.Sprintf("raft{id=%d %v term=%d lead=%d}", r.id, r.role, r.term, r.lead)
}
