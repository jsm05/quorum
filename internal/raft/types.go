package raft

import "fmt"

// ID names a member of the cluster.
type ID int

// None means "no node": no vote cast, no known leader.
const None ID = -1

// EntryType says what a log entry is for.
type EntryType uint8

const (
	EntryNormal EntryType = 0 // a client command
	EntryNoOp   EntryType = 1 // appended by a new leader (paper section 8)
)

// Entry is one log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// HardState is the part of Raft's state that must survive a crash
// (paper Figure 2: currentTerm and votedFor; commit is kept as a hint).
type HardState struct {
	Term   uint64
	Vote   ID
	Commit uint64
}

// MsgType is the kind of a Raft message.
type MsgType uint8

const (
	MsgPreVote     MsgType = iota + 1 // "would you vote for me?" (thesis 9.6), does not change terms
	MsgPreVoteResp                    //
	MsgVote                           // RequestVote
	MsgVoteResp                       //
	MsgApp                            // AppendEntries, also used as the heartbeat
	MsgAppResp                        //
	MsgSnap                           // InstallSnapshot, one chunk
	MsgSnapResp                       //
)

var msgNames = map[MsgType]string{
	MsgPreVote: "PreVote", MsgPreVoteResp: "PreVoteResp", MsgVote: "Vote",
	MsgVoteResp: "VoteResp", MsgApp: "App", MsgAppResp: "AppResp",
	MsgSnap: "Snap", MsgSnapResp: "SnapResp",
}

func (t MsgType) String() string {
	if s, ok := msgNames[t]; ok {
		return s
	}
	return fmt.Sprintf("MsgType(%d)", t)
}

// Message is one Raft RPC or reply. Which fields matter depends on Type:
//
//	PreVote, Vote       Index, LogTerm = candidate's last log index and term
//	App                 Index, LogTerm = index and term of the entry before Entries
//	                    Entries, Commit = leader's commit index
//	AppResp (success)   Index = last index the follower now matches
//	AppResp (Reject)    RejectHint, LogTerm = where the follower's log conflicts
//	Snap                Snapshot = one chunk of the leader's snapshot
//	SnapResp            Index = snapshot index, RejectHint = next offset wanted,
//	                    Commit = follower's commit (>= Index once installed)
type Message struct {
	Type       MsgType
	From, To   ID
	Term       uint64
	LogTerm    uint64
	Index      uint64
	Entries    []Entry
	Commit     uint64
	Reject     bool
	RejectHint uint64
	Snapshot   *SnapshotChunk
	Context    uint64 // ReadIndex round this heartbeat belongs to; echoed in the reply
}

// ReadState says a read with this context may be served once the state
// machine has applied up to Index (thesis 6.4).
type ReadState struct {
	Ctx   uint64
	Index uint64
}

// SnapshotMeta identifies a snapshot: the last log entry it covers.
type SnapshotMeta struct {
	Index uint64
	Term  uint64
}

// Snapshot is a whole snapshot: metadata plus the state machine's bytes.
type Snapshot struct {
	Meta SnapshotMeta
	Data []byte

	// Lazy, if set and Data is nil, builds a snapshot when a follower
	// first needs one: of the state as it is then, so its Meta may be
	// newer than this one's. Leader side only; the driver uses it so that
	// taking a checkpoint does not mean serialising the whole state.
	Lazy func() Snapshot
}

// SnapshotChunk is one piece of a snapshot in transit.
type SnapshotChunk struct {
	Index, Term uint64
	Offset      uint64
	Total       uint64
	Data        []byte
}

// Role is what a node currently is.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"Follower", "PreCandidate", "Candidate", "Leader"}[r]
}

// Ready is the work the caller must do after feeding Raft an event. See the
// package doc for the order.
type Ready struct {
	Snapshot         *Snapshot   // follower: install this first (save it, restore the state machine)
	HardState        *HardState  // nil if unchanged since the last Ready
	Entries          []Entry     // new or replaced log entries to persist
	Messages         []Message   // send after HardState and Entries are durable
	CommittedEntries []Entry     // apply in order
	ReadStates       []ReadState // reads confirmed by a majority: serve once applied to Index
}

// Status is a read-only snapshot of a node, for tests and the simulator's
// invariant checks.
type Status struct {
	ID        ID
	Role      Role
	Term      uint64
	Vote      ID
	Lead      ID
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	LastTerm  uint64
	Stabled   uint64 // highest index known to be durable on this node
	SelfMatch uint64 // leader only: index this node counts itself as having
	SnapIndex uint64 // last index covered by the snapshot the log starts after
}
