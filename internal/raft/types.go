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
//	SnapResp            Index = snapshot index, RejectHint = next chunk wanted,
//	                    Reject = that chunk arrived out of order,
//	                    Context = the transfer (SnapshotChunk.Stream) it answers,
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

// Snapshot is the leader's latest snapshot: its metadata, and either the
// state machine's bytes (Data) or a way to stream them (Open).
type Snapshot struct {
	Meta SnapshotMeta
	Data []byte

	// Open, if set, is used instead of Data: it starts a stream of the
	// state machine as it is when called, so the stream's Meta may be newer
	// than this one's (the log behind it is still there). The driver uses
	// it so that a checkpoint never serialises the whole state, and a
	// transfer never holds it all in memory (A6, M15).
	Open func() SnapshotStream
}

// SnapshotStream produces a snapshot in chunks, on the caller's goroutine.
// Next returns the next chunk of at most about max bytes, and last is true
// for the final one. The bytes are the state machine's business.
type SnapshotStream interface {
	Meta() SnapshotMeta
	Next(max int) (data []byte, last bool)
	Close()
}

// SnapshotChunk is one piece of a snapshot in transit. Stream names the
// transfer (unique per leader term), Seq counts its chunks from 0, and Last
// marks the final one.
type SnapshotChunk struct {
	Index, Term uint64
	Stream      uint64
	Seq         uint64
	Last        bool
	Data        []byte
}

// SnapshotPiece is a received chunk for the driver to feed to the state
// machine, in order. Seq 0 starts a new snapshot (dropping any partial
// one); the Ready that completes it also carries Ready.Snapshot.
type SnapshotPiece struct {
	Meta SnapshotMeta
	Seq  uint64
	Data []byte
	Last bool
}

// byteStream streams a Snapshot's Data.
type byteStream struct {
	meta SnapshotMeta
	data []byte
	off  int
}

func (b *byteStream) Meta() SnapshotMeta { return b.meta }
func (b *byteStream) Close()             {}
func (b *byteStream) Next(max int) ([]byte, bool) {
	end := min(b.off+max, len(b.data))
	d := b.data[b.off:end]
	b.off = end
	return d, end == len(b.data)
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
	SnapshotPieces   []SnapshotPiece // follower: feed these to the state machine first, in order
	Snapshot         *Snapshot       // follower: the pieces completed this snapshot (Meta only): install it
	HardState        *HardState      // nil if unchanged since the last Ready
	Entries          []Entry         // new or replaced log entries to persist
	Messages         []Message       // send after HardState and Entries are durable
	CommittedEntries []Entry         // apply in order
	ReadStates       []ReadState     // reads confirmed by a majority: serve once applied to Index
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
