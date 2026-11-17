package node

import (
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
	hs, log, err := rebuild(recs)
	if err != nil {
		t.Fatal(err)
	}
	if len(log) != 2 || log[0].Term != 1 || log[1].Term != 2 {
		t.Fatalf("log %+v, want terms [1 2]", log)
	}
	if hs.Term != 2 || hs.Vote != 1 || hs.Commit != 2 {
		t.Fatalf("hard state %+v, want term 2 vote 1 commit capped to 2", hs)
	}
	if _, _, err := rebuild([]wal.Record{entryRec(1, 1), entryRec(3, 1)}); err == nil {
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
