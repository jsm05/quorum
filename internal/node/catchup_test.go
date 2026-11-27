package node

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/vfs"
)

// testCluster runs nodes in lockstep: each round delivers the messages sent
// in the previous round (unless their link is cut) and fires every timer
// once (one 10 ms tick).
type testCluster struct {
	t     *testing.T
	ids   []raft.ID
	nodes map[raft.ID]*Node
	envs  map[raft.ID]*clusterEnv
	queue []envelope
	cut   map[raft.ID]bool // isolated nodes
	sent  map[raft.MsgType]int
}

type envelope struct {
	from, to raft.ID
	m        raft.Message
}

type clusterEnv struct {
	c      *testCluster
	id     raft.ID
	fs     *vfs.CrashFS
	rng    *rand.Rand
	timers []func()
}

func (e *clusterEnv) Send(to raft.ID, m raft.Message) {
	e.c.queue = append(e.c.queue, envelope{from: e.id, to: to, m: m})
	e.c.sent[m.Type]++
}
func (e *clusterEnv) After(_ time.Duration, fn func()) { e.timers = append(e.timers, fn) }
func (e *clusterEnv) FS() vfs.FS                       { return e.fs }
func (e *clusterEnv) Rand() *rand.Rand                 { return e.rng }
func (e *clusterEnv) Logf(string, ...any)              {}

func newTestCluster(t *testing.T, n int, cfg Config) *testCluster {
	c := &testCluster{t: t, nodes: map[raft.ID]*Node{}, envs: map[raft.ID]*clusterEnv{},
		cut: map[raft.ID]bool{}, sent: map[raft.MsgType]int{}}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, raft.ID(i))
	}
	for _, id := range c.ids {
		env := &clusterEnv{c: c, id: id, fs: vfs.NewCrashFS(rand.New(rand.NewPCG(uint64(id), 7))),
			rng: rand.New(rand.NewPCG(uint64(id), 11))}
		nc := cfg
		nc.ID, nc.Peers = id, c.ids
		nd, err := Start(nc, env, nil)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id], c.envs[id] = nd, env
	}
	return c
}

func (c *testCluster) round() {
	q := c.queue
	c.queue = nil
	for _, e := range q {
		if c.cut[e.from] || c.cut[e.to] {
			continue
		}
		c.nodes[e.to].Receive(e.m)
	}
	for _, id := range c.ids {
		env := c.envs[id]
		ts := env.timers
		env.timers = nil
		for _, fn := range ts {
			fn()
		}
	}
	for _, id := range c.ids {
		if c.nodes[id].Dead() {
			c.t.Fatalf("node %d died", id)
		}
	}
}

func (c *testCluster) leader() (raft.ID, bool) {
	for _, id := range c.ids {
		if !c.cut[id] && c.nodes[id].Status().Role == raft.Leader {
			return id, true
		}
	}
	return 0, false
}

func (c *testCluster) waitLeader() raft.ID {
	for i := 0; i < 2000; i++ {
		if l, ok := c.leader(); ok {
			return l
		}
		c.round()
	}
	c.t.Fatal("no leader")
	return 0
}

// put proposes a put of a padded item through the current leader.
func (c *testCluster) put(key string, size int) {
	l, ok := c.leader()
	if !ok {
		return
	}
	cmd := kv.Encode(kv.Command{Kind: kv.CmdPut, Key: key, Item: kv.Item{"pad": kv.S(strings.Repeat("x", size))}})
	_ = c.nodes[l].Propose(cmd, nil)
}

// A follower that misses enough writes to need a snapshot catches up
// while the leader keeps taking writes and cutting its log, with a state
// many chunks long. Before M15 every new checkpoint restarted the transfer
// from the first chunk and each chunk waited for the previous one's reply,
// so a transfer longer than the time between checkpoints never finished
// (the snapshot cascade in FAILURE_LOG).
func TestLaggingFollowerCatchesUpUnderLoad(t *testing.T) {
	cfg := Config{
		Engine:            EngineLSM,
		LSM:               lsm.Options{MemtableSize: 64 << 10, DisableWAL: true, ManualMaintenance: true},
		LazySnapshot:      true,
		SendBeforeFsync:   true,
		LazyCommit:        true,
		SnapshotThreshold: 50,
		TrailingEntries:   10,
		SnapshotChunk:     1024,
	}
	c := newTestCluster(t, 3, cfg)
	l := c.waitLeader()
	// About 300 KB of state: about 300 chunks.
	for i := 0; i < 750; i++ {
		c.put(fmt.Sprintf("k%04d", i), 400)
		if i%25 == 0 {
			c.round()
		}
	}
	for i := 0; i < 50; i++ {
		c.round()
	}
	f := c.ids[0]
	if f == l {
		f = c.ids[1]
	}
	c.cut[f] = true
	for i := 0; i < 200; i++ {
		c.put(fmt.Sprintf("k%04d", i), 400) // overwrite: the log moves, the state size stays
		c.round()
	}
	c.cut[f] = false
	// Keep writing two entries a round: a checkpoint (and a new snapshot)
	// every 25 rounds, while the transfer needs hundreds of chunks.
	caught := -1
	for r := 0; r < 3000; r++ {
		c.put(fmt.Sprintf("k%04d", r%750), 400)
		c.put(fmt.Sprintf("k%04d", (r+375)%750), 400)
		c.round()
		ls, fst := c.nodes[l].Status(), c.nodes[f].Status()
		if ls.Role == raft.Leader && fst.Applied+20 >= ls.Commit && c.nodes[f].SnapIndex() > 0 {
			caught = r
			break
		}
	}
	if caught < 0 {
		ls, fst := c.nodes[l].Status(), c.nodes[f].Status()
		t.Fatalf("follower %d never caught up: applied %d, leader commit %d; snapshot chunks sent %d",
			f, fst.Applied, ls.Commit, c.sent[raft.MsgSnap])
	}
	// Quiet down: same state everywhere.
	for i := 0; i < 300; i++ {
		c.round()
	}
	if c.nodes[f].StateHash() != c.nodes[l].StateHash() {
		t.Fatal("follower state differs from the leader's after catching up")
	}
	t.Logf("caught up after %d rounds, %d snapshot chunks sent", caught, c.sent[raft.MsgSnap])
}
