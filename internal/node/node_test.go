package node

import (
	"errors"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/vfs"
	"github.com/jsm05/quorum/internal/wal"
)

func TestCodecRoundTrip(t *testing.T) {
	e := raft.Entry{Index: 7, Term: 3, Type: raft.EntryNoOp, Data: []byte("abc")}
	got, err := decodeEntry(encodeEntry(e))
	if err != nil || !reflect.DeepEqual(got, e) {
		t.Fatalf("entry round trip: %+v, %v", got, err)
	}
	hs := raft.HardState{Term: 9, Vote: raft.None, Commit: 4}
	gotHS, err := decodeHardState(encodeHardState(hs))
	if err != nil || gotHS != hs {
		t.Fatalf("hard state round trip: %+v, %v", gotHS, err)
	}
	if _, err := decodeEntry([]byte{1, 2}); err == nil {
		t.Fatal("short entry decoded without error")
	}
}

func entryRec(index, term uint64) wal.Record {
	return wal.Record{Type: wal.TypeEntry, Data: encodeEntry(raft.Entry{Index: index, Term: term})}
}

// TestRebuildOverride is T3.7: a later record for an index replaces it and
// everything after it, and the last hard state wins.
func TestRebuildOverride(t *testing.T) {
	recs := []wal.Record{
		entryRec(1, 1), entryRec(2, 1), entryRec(3, 1),
		{Type: wal.TypeHardState, Data: encodeHardState(raft.HardState{Term: 1, Vote: 0, Commit: 1})},
		entryRec(2, 2), // a new leader replaced index 2 onwards
		{Type: wal.TypeHardState, Data: encodeHardState(raft.HardState{Term: 2, Vote: 1, Commit: 9})},
	}
	hs, log, err := rebuild(recs, raft.SnapshotMeta{})
	if err != nil {
		t.Fatal(err)
	}
	if len(log) != 2 || log[0].Term != 1 || log[1].Term != 2 {
		t.Fatalf("log %+v, want terms [1 2]", log)
	}
	if hs.Term != 2 || hs.Vote != 1 || hs.Commit != 2 {
		t.Fatalf("hard state %+v, want term 2 vote 1 commit capped to 2", hs)
	}
	if _, _, err := rebuild([]wal.Record{entryRec(1, 1), entryRec(3, 1)}, raft.SnapshotMeta{}); err == nil {
		t.Fatal("a gap in the log was accepted")
	}
}

// fakeEnv runs timers by hand and collects sent messages.
type fakeEnv struct {
	fs     *vfs.CrashFS
	sent   []raft.Message
	timers []func()
}

func (e *fakeEnv) Send(to raft.ID, m raft.Message)  { e.sent = append(e.sent, m) }
func (e *fakeEnv) After(d time.Duration, fn func()) { e.timers = append(e.timers, fn) }
func (e *fakeEnv) FS() vfs.FS                       { return e.fs }
func (e *fakeEnv) Rand() *rand.Rand                 { return rand.New(rand.NewPCG(1, 2)) }
func (e *fakeEnv) Logf(string, ...any)              {}

func (e *fakeEnv) runTimers(rounds int) {
	for i := 0; i < rounds; i++ {
		ts := e.timers
		e.timers = nil
		for _, fn := range ts {
			fn()
		}
	}
}

// A single-node cluster elects itself, persists its term and vote, and gets
// them back after a crash and restart from the WAL.
func TestSingleNodeRestartFromWAL(t *testing.T) {
	fs := vfs.NewCrashFS(rand.New(rand.NewPCG(1, 1)))
	env := &fakeEnv{fs: fs}
	n, err := Start(Config{ID: 0, Peers: []raft.ID{0}}, env, nil)
	if err != nil {
		t.Fatal(err)
	}
	env.runTimers(100)
	st := n.Status()
	if st.Role != raft.Leader || st.Term == 0 {
		t.Fatalf("status %+v, want leader with a term", st)
	}
	if n.SyncedHardState().Term != st.Term || n.SyncedHardState().Vote != 0 {
		t.Fatalf("synced %+v does not match status %+v", n.SyncedHardState(), st)
	}

	fs.Crash()
	fs.Restart(vfs.RestartOptions{})
	env2 := &fakeEnv{fs: fs}
	n2, err := Start(Config{ID: 0, Peers: []raft.ID{0}}, env2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if st2 := n2.Status(); st2.Term != st.Term || st2.Vote != 0 {
		t.Fatalf("after restart term %d vote %d, want %d and 0", st2.Term, st2.Vote, st.Term)
	}
}

// With a disk latency, nothing is sent until PersistDone fires.
func TestDiskLatencyHoldsMessages(t *testing.T) {
	fs := vfs.NewCrashFS(rand.New(rand.NewPCG(1, 1)))
	env := &fakeEnv{fs: fs}
	n, err := Start(Config{ID: 1, Peers: []raft.ID{1, 2, 3}, DiskLatency: time.Millisecond}, env, nil)
	if err != nil {
		t.Fatal(err)
	}
	n.Receive(raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: 5})
	if len(env.sent) != 0 {
		t.Fatalf("sent %v before the vote was durable", env.sent)
	}
	if n.SyncedHardState().Vote != 2 {
		t.Fatalf("vote not written: %+v", n.SyncedHardState())
	}
	// The PersistDone timer is the last one queued.
	env.timers[len(env.timers)-1]()
	if len(env.sent) != 1 || env.sent[0].Type != raft.MsgVoteResp || env.sent[0].Reject {
		t.Fatalf("after PersistDone sent %+v, want one granted vote", env.sent)
	}
}

// A proposal on a single-node cluster is applied and its proposer gets the
// state machine's result.
func TestProposeReturnsResult(t *testing.T) {
	fs := vfs.NewCrashFS(rand.New(rand.NewPCG(1, 1)))
	env := &fakeEnv{fs: fs}
	n, err := Start(Config{ID: 0, Peers: []raft.ID{0}}, env, nil)
	if err != nil {
		t.Fatal(err)
	}
	env.runTimers(100)
	var got []kv.Result
	done := func(r kv.Result, err error) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	must(n.Propose(kv.Encode(kv.Command{Kind: kv.CmdRegister}), done))
	sess := got[0].Session
	must(n.Propose(kv.Encode(kv.Command{Kind: kv.CmdUpdate, Session: sess, Seq: 1, Key: "acct",
		Update: &kv.Update{Add: []kv.AddAction{{Attr: "balance", Delta: 7}}}, ReturnNew: true}), done))
	if len(got) != 2 || got[1].Status != kv.StatusOK || got[1].Item["balance"].N != 7 {
		t.Fatalf("results %+v", got)
	}
}

// rebuild with a snapshot keeps only the entries after it, accepts a jump
// the snapshot covers, refuses a gap it does not cover (INV-12), and drops
// the log if it disagrees with the snapshot at its index.
func TestRebuildWithSnapshot(t *testing.T) {
	snap := raft.SnapshotMeta{Index: 3, Term: 1}
	_, log, err := rebuild([]wal.Record{entryRec(1, 1), entryRec(2, 1), entryRec(3, 1), entryRec(4, 2)}, snap)
	if err != nil || len(log) != 1 || log[0].Index != 4 {
		t.Fatalf("log %+v, %v; want just entry 4", log, err)
	}
	// Old log 1..2, then (after an installed snapshot at 3) entries from 4.
	_, log, err = rebuild([]wal.Record{entryRec(1, 1), entryRec(2, 1), entryRec(4, 2)}, snap)
	if err != nil || len(log) != 1 || log[0].Index != 4 {
		t.Fatalf("jump covered by snapshot: %+v, %v", log, err)
	}
	// A gap past the snapshot is refused.
	if _, _, err = rebuild([]wal.Record{entryRec(5, 2)}, snap); !errors.Is(err, ErrLogGap) {
		t.Fatalf("gap: err = %v, want ErrLogGap", err)
	}
	// The log has index 3 in term 2 but the snapshot says term 1: drop it.
	_, log, err = rebuild([]wal.Record{entryRec(1, 1), entryRec(2, 1), entryRec(3, 2), entryRec(4, 2)}, snap)
	if err != nil || len(log) != 0 {
		t.Fatalf("mismatch: %+v, %v; want empty log", log, err)
	}
}

// A single node snapshots every 10 entries, keeps its WAL short, and comes
// back after a crash with the same state.
func TestSnapshotAndRestart(t *testing.T) {
	fs := vfs.NewCrashFS(rand.New(rand.NewPCG(1, 1)))
	cfg := Config{ID: 0, Peers: []raft.ID{0}, SnapshotThreshold: 10, TrailingEntries: 2}
	env := &fakeEnv{fs: fs}
	n, err := Start(cfg, env, nil)
	if err != nil {
		t.Fatal(err)
	}
	env.runTimers(100)
	var sess uint64
	n.Propose(kv.Encode(kv.Command{Kind: kv.CmdRegister}), func(r kv.Result, _ error) { sess = r.Session })
	for i := 1; i <= 35; i++ {
		n.Propose(kv.Encode(kv.Command{Kind: kv.CmdUpdate, Session: sess, Seq: uint64(i), Key: "a",
			Update: &kv.Update{Add: []kv.AddAction{{Attr: "v", Delta: 1}}}}), nil)
	}
	if n.SnapIndex() < 30 {
		t.Fatalf("snapshot index %d, want at least 30", n.SnapIndex())
	}
	if n.WALSegments() > 2 {
		t.Fatalf("%d WAL segments after snapshots, want at most 2", n.WALSegments())
	}
	before := n.StateHash()
	fs.Crash()
	fs.Restart(vfs.RestartOptions{})
	n2, err := Start(cfg, &fakeEnv{fs: fs}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n2.StateHash() != before {
		t.Fatal("state after restart differs from before")
	}
	if it, _ := n2.SM().Get("a"); it["v"].N != 35 {
		t.Fatalf("v = %d after restart, want 35", it["v"].N)
	}
}

// M16: the server now hands a node several peer messages inside one Batch.
// Nothing is sent until the single persist that covers all of them is
// durable, and then every message gets its answer.
func TestBatchedReceivesPersistOnceBeforeReplying(t *testing.T) {
	fs := vfs.NewCrashFS(rand.New(rand.NewPCG(1, 1)))
	env := &fakeEnv{fs: fs}
	n, err := Start(Config{ID: 1, Peers: []raft.ID{1, 2, 3}, DiskLatency: time.Millisecond}, env, nil)
	if err != nil {
		t.Fatal(err)
	}
	var prev uint64
	n.Batch(func() {
		for i := uint64(1); i <= 3; i++ {
			var prevTerm uint64 // the entry before the first is index 0, term 0
			if prev > 0 {
				prevTerm = 1
			}
			n.Receive(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: 1, Index: prev, LogTerm: prevTerm,
				Entries: []raft.Entry{{Index: i, Term: 1, Data: []byte{byte(i)}}}})
			prev = i
		}
	})
	if len(env.sent) != 0 {
		t.Fatalf("sent %v before the batch was durable", env.sent)
	}
	if got := len(env.timers); got == 0 {
		t.Fatal("no PersistDone pending")
	}
	env.timers[len(env.timers)-1]() // PersistDone for the one write covering all three
	acks := 0
	for _, m := range env.sent {
		if m.Type == raft.MsgAppResp && !m.Reject {
			acks++
		}
	}
	if acks != 3 || n.Status().Stabled != 3 {
		t.Fatalf("after one persist: %d acks, stabled %d; want 3 and 3 (sent %+v)", acks, n.Status().Stabled, env.sent)
	}
}
