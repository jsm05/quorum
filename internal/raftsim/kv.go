package raftsim

import (
	"fmt"
	"slices"
	"time"

	"github.com/jsm05/quorum/internal/bugs"
	"github.com/jsm05/quorum/internal/check"
	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/sim"
)

// The client protocol (DESIGN 8.6) as simulated messages.

// KVRequest asks a node to run a command. Nonce matches the reply to the
// request inside one client.
type KVRequest struct {
	Nonce uint64
	Cmd   kv.Command
}

// KVReply answers a KVRequest.
type KVReply struct {
	Nonce     uint64
	Result    kv.Result
	NotLeader bool    // ask someone else
	Hint      raft.ID // who this node thinks leads, or raft.None
	Lost      bool    // the proposal was cut by a leader change: retry
}

// ClientConfig sets the client's timing.
type ClientConfig struct {
	AttemptTimeout time.Duration // per try
	Deadline       time.Duration // give up (unknown outcome) after this long
	MaxThink       time.Duration // random pause between operations
	BackoffBase    time.Duration // first retry backoff; doubles, with full jitter
	BackoffCap     time.Duration
}

// DefaultClientConfig matches DESIGN 8.6 and 8.7.
var DefaultClientConfig = ClientConfig{
	AttemptTimeout: time.Second,
	Deadline:       10 * time.Second,
	MaxThink:       400 * time.Millisecond,
	BackoffBase:    20 * time.Millisecond,
	BackoffCap:     time.Second,
}

// ---- Server side ----

// handleClient runs on a node when a client request arrives.
func (p *proc) handleClient(from sim.NodeID, req KVRequest) {
	if p.n == nil {
		return
	}
	reply := func(r KVReply) {
		r.Nonce = req.Nonce
		p.env.Send(from, r)
	}
	st := p.n.Status()
	cmd := req.Cmd

	// Planted bugs B01 and B02: answer reads from local state.
	if cmd.Kind == kv.CmdGet && (bugs.On(bugs.B02) || (bugs.On(bugs.B01) && st.Role == raft.Leader)) {
		it, ok := p.n.SM().Get(cmd.Key)
		reply(KVReply{Result: kv.Result{Status: kv.StatusOK, Found: ok, Item: it}})
		return
	}
	if st.Role != raft.Leader {
		reply(KVReply{NotLeader: true, Hint: st.Lead})
		return
	}
	isWrite := cmd.Kind == kv.CmdPut || cmd.Kind == kv.CmdUpdate || cmd.Kind == kv.CmdDelete
	// Planted bug B10: check the condition now, on the leader, instead of at
	// apply time.
	if bugs.On(bugs.B10) && isWrite && cmd.Cond != nil {
		if !p.n.SM().CondHolds(cmd.Key, cmd.Cond) {
			reply(KVReply{Result: kv.Result{Status: kv.StatusConditionFailed}})
			return
		}
		cmd.Cond = nil
	}
	if cmd.Kind == kv.CmdGet && !p.run.Cfg.ReadsThroughLog {
		// ReadIndex: confirm leadership with a majority, no log entry (M6).
		err := p.n.Read(cmd.Key, func(r kv.Result, err error) {
			if err != nil {
				reply(KVReply{Lost: true})
				return
			}
			reply(KVReply{Result: r})
		})
		if err != nil {
			reply(KVReply{NotLeader: true, Hint: st.Lead})
		}
		return
	}
	data := kv.Encode(cmd)
	// Planted bug B03: acknowledge a write before it is committed.
	if bugs.On(bugs.B03) && isWrite {
		if p.n.Propose(data, nil) == nil {
			reply(KVReply{Result: p.n.SM().Preview(data)})
		} else {
			reply(KVReply{NotLeader: true, Hint: st.Lead})
		}
		return
	}
	err := p.n.Propose(data, func(r kv.Result, err error) {
		if err != nil {
			reply(KVReply{Lost: true})
			return
		}
		reply(KVReply{Result: r})
	})
	if err != nil {
		reply(KVReply{NotLeader: true, Hint: st.Lead})
	}
}

// ---- Client side ----

type clientState uint8

const (
	idle clientState = iota
	registering
	running
)

// kvClient is a simulated client following DESIGN 8.6: open a session,
// then one operation at a time with (session, seq), retrying the same seq
// until a deadline, after which the outcome is unknown and the session is
// thrown away.
type kvClient struct {
	run    *Run
	id     sim.NodeID
	index  int
	rng    *rand64
	cfg    ClientConfig
	stopAt time.Duration

	target  raft.ID
	session uint64
	seq     uint64
	script  []check.Input // if set, run these instead of the workload

	state   clientState
	nonce   uint64
	attempt int
	tries   int // retries of the current request, for backoff
	cmd     kv.Command
	in      check.Input
	op      check.OpID
	started time.Duration
}

type rand64 struct {
	r interface{ Int64N(int64) int64 }
}

func (r *rand64) between(lo, hi time.Duration) time.Duration {
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(r.r.Int64N(int64(hi-lo)+1))
}

func (c *kvClient) world() *sim.World { return c.run.World }

func (c *kvClient) start() { c.think() }

func (c *kvClient) think() {
	c.state = idle
	if c.world().Now() >= c.stopAt || (c.script != nil && len(c.script) == 0) {
		return
	}
	c.world().After(c.rng.between(0, c.cfg.MaxThink), "client-op", int(c.id), 0, c.next)
}

func (c *kvClient) next() {
	if c.world().Now() >= c.stopAt {
		return
	}
	if c.session == 0 {
		c.state = registering
		c.cmd = kv.Command{Kind: kv.CmdRegister}
		c.run.kv.registrations++
	} else {
		c.state = running
		if c.script != nil {
			c.in, c.script = c.script[0], c.script[1:]
		} else {
			c.in = c.run.kv.workload.Next(c.index)
		}
		c.seq++
		c.cmd = toCommand(c.in, c.session, c.seq)
		c.op = c.run.kv.invoke(c.index, c.in, c.session, c.seq)
	}
	c.nonce++
	c.tries = 0
	c.started = c.world().Now()
	c.send()
}

func (c *kvClient) send() {
	c.attempt++
	a := c.attempt
	c.run.Host.Network().Send(c.id, sim.NodeID(c.target), KVRequest{Nonce: c.nonce, Cmd: c.cmd})
	c.world().After(c.cfg.AttemptTimeout, "client-timeout", int(c.id), a, func() { c.timeout(a) })
}

// retryLater resends after an exponential backoff with full jitter.
func (c *kvClient) retryLater() {
	c.tries++
	backoff := c.cfg.BackoffBase << min(c.tries, 6)
	backoff = min(backoff, c.cfg.BackoffCap)
	c.attempt++ // cancel the pending timeout
	a := c.attempt
	c.world().After(c.rng.between(0, backoff), "client-retry", int(c.id), a, func() {
		if a == c.attempt {
			c.send()
		}
	})
}

func (c *kvClient) expired() bool { return c.world().Now()-c.started >= c.cfg.Deadline }

func (c *kvClient) timeout(attempt int) {
	if c.state == idle || attempt != c.attempt {
		return
	}
	if c.expired() {
		c.giveUp()
		return
	}
	c.target = (c.target + 1) % raft.ID(c.run.Cfg.Servers)
	c.send()
}

// giveUp ends the current request with an unknown outcome and drops the
// session: its next seq could otherwise collide with a write that did land.
func (c *kvClient) giveUp() {
	if c.state == running {
		c.run.kv.abandon(c.op, c.world().Now())
	}
	c.session, c.seq = 0, 0
	c.think()
}

func (c *kvClient) receive(r KVReply) {
	if c.state == idle || r.Nonce != c.nonce {
		return // late or duplicated reply to an earlier request
	}
	switch {
	case r.NotLeader:
		if r.Hint != raft.None {
			c.target = r.Hint
			c.run.kv.hintsFollowed++
		} else {
			c.target = (c.target + 1) % raft.ID(c.run.Cfg.Servers)
		}
		c.retryOrGiveUp()
		return
	case r.Lost:
		c.retryOrGiveUp()
		return
	}
	if c.state == registering {
		if r.Result.Status == kv.StatusOK {
			c.session = r.Result.Session
		}
		c.think()
		return
	}
	switch r.Result.Status {
	case kv.StatusOK, kv.StatusConditionFailed:
		out := fromResult(c.in, r.Result)
		c.run.kv.complete(c.op, out)
		c.run.kv.workload.Observe(c.index, c.in, out)
		c.think()
	default:
		// SessionExpired (or anything unexpected): the command may have
		// landed in an earlier attempt. Unknown outcome, new session.
		if r.Result.Status != kv.StatusSessionExpired {
			c.run.kv.unexpected = append(c.run.kv.unexpected, fmt.Sprintf("client %d: status %d for %s", c.index, r.Result.Status, c.in))
		}
		c.giveUp()
	}
}

func (c *kvClient) retryOrGiveUp() {
	if c.expired() {
		c.giveUp()
		return
	}
	c.retryLater()
}

// toCommand maps a checker operation to a DynamoDB-style command on the
// item's single integer attribute "v" (TEST_SPEC section 4).
func toCommand(in check.Input, session, seq uint64) kv.Command {
	c := kv.Command{Session: session, Seq: seq, Key: in.Key}
	v := func(n int64) *kv.Value { x := kv.N(n); return &x }
	switch in.Kind {
	case check.OpGet:
		c.Kind = kv.CmdGet
	case check.OpPut:
		c.Kind, c.Item = kv.CmdPut, kv.Item{"v": kv.N(in.Value)}
	case check.OpPutIfAbsent:
		c.Kind, c.Item = kv.CmdPut, kv.Item{"v": kv.N(in.Value)}
		c.Cond = &kv.Cond{Op: kv.CondNotExists, Attr: "v"}
	case check.OpCas:
		c.Kind = kv.CmdUpdate
		c.Update = &kv.Update{Set: []kv.SetAction{{Attr: "v", Value: kv.N(in.Value)}}}
		c.Cond = &kv.Cond{Op: kv.CondCmp, Attr: "v", Cmp: kv.CmpEq, Value: v(in.Old)}
	case check.OpDebit:
		c.Kind, c.ReturnNew = kv.CmdUpdate, true
		c.Update = &kv.Update{Add: []kv.AddAction{{Attr: "v", Delta: -in.Value}}}
		c.Cond = &kv.Cond{Op: kv.CondCmp, Attr: "v", Cmp: kv.CmpGe, Value: v(in.Value)}
	case check.OpCredit:
		c.Kind, c.ReturnNew = kv.CmdUpdate, true
		c.Update = &kv.Update{Add: []kv.AddAction{{Attr: "v", Delta: in.Value}}}
	case check.OpDelete:
		c.Kind = kv.CmdDelete
	case check.OpDeleteIfExists:
		c.Kind = kv.CmdDelete
		c.Cond = &kv.Cond{Op: kv.CondExists, Attr: "v"}
	}
	return c
}

// fromResult maps a command's result back to the checker's output.
func fromResult(in check.Input, r kv.Result) check.Output {
	switch in.Kind {
	case check.OpGet:
		if !r.Found {
			return check.Output{}
		}
		return check.Output{Found: true, Value: r.Item["v"].N}
	case check.OpDebit, check.OpCredit:
		if r.Status != kv.StatusOK {
			return check.Output{}
		}
		return check.Output{OK: true, Value: r.Item["v"].N}
	default:
		return check.Output{OK: r.Status == kv.StatusOK}
	}
}

// ---- Bookkeeping for the checks ----

type sq struct{ session, seq uint64 }

// kvRecord is one invoked operation, as the harness saw it.
type kvRecord struct {
	in       check.Input
	sq       sq
	out      check.Output
	definite bool
	call     int // order of the invoke among all invokes and completions
	ret      int
	invoked  time.Duration
}

// kvState holds everything about client operations in one run.
type kvState struct {
	rec      *check.Recorder
	workload *check.Workload
	clients  []*kvClient
	records  []*kvRecord // by OpID
	clock    int

	registrations, hintsFollowed int
	abandonedAfterHeal           int
	unexpected                   []string
	freshWrites                  map[sq]bool // INV-9
	result                       check.Result
}

func (k *kvState) invoke(client int, in check.Input, session, seq uint64) check.OpID {
	id := k.rec.Invoke(client, in)
	k.clock++
	k.records = append(k.records, &kvRecord{in: in, sq: sq{session, seq}, call: k.clock})
	return id
}

func (k *kvState) complete(id check.OpID, out check.Output) {
	if err := k.rec.Complete(id, out); err != nil {
		panic(err)
	}
	k.clock++
	r := k.records[id]
	r.out, r.definite, r.ret = out, true, k.clock
}

func (k *kvState) abandon(id check.OpID, now time.Duration) {
	if err := k.rec.Abandon(id); err != nil {
		panic(err)
	}
	_ = now
}

// startClients creates and starts the configured clients.
func (r *Run) startClients() {
	k := &kvState{
		rec:         check.NewRecorder(),
		workload:    check.NewWorkload(r.World.Rand(sim.StreamWorkload), r.Cfg.Keys),
		freshWrites: map[sq]bool{},
	}
	r.kv = k
	rng := &rand64{r.World.Rand(sim.StreamClients)}
	end := r.Cfg.FaultTime + r.Cfg.QuiesceTime
	for i := 0; i < r.Cfg.Clients; i++ {
		c := &kvClient{run: r, id: sim.ClientBase + sim.NodeID(i), index: i, rng: rng,
			cfg: r.Cfg.Client, stopAt: end - r.Cfg.Client.Deadline, target: 0}
		if r.Cfg.ClientScript != nil {
			c.script = slices.Clone(r.Cfg.ClientScript[i])
		}
		k.clients = append(k.clients, c)
	}
	for _, c := range k.clients {
		c.start()
	}
}

// deliverToClient routes a reply from the network to its client.
func (r *Run) deliverToClient(to sim.NodeID, payload any) {
	if r.kv == nil {
		return
	}
	i := int(to - sim.ClientBase)
	if rep, ok := payload.(KVReply); ok && i >= 0 && i < len(r.kv.clients) {
		r.kv.clients[i].receive(rep)
	}
}

// onCanonicalApply runs once per log index, for the first node to apply it.
// INV-9: a write's (session, seq) changes state at most once.
func (k *kvState) onCanonicalApply(e raft.Entry, res kv.Result) string {
	if e.Type != raft.EntryNormal {
		return ""
	}
	c, err := kv.Decode(e.Data)
	if err != nil || c.Session == 0 || (c.Kind != kv.CmdPut && c.Kind != kv.CmdUpdate && c.Kind != kv.CmdDelete) {
		return ""
	}
	key := sq{c.Session, c.Seq}
	if res.Fresh {
		if k.freshWrites[key] {
			return fmt.Sprintf("INV-9: session %d seq %d took effect twice (second time at index %d)", c.Session, c.Seq, e.Index)
		}
		k.freshWrites[key] = true
	}
	return ""
}

// witness is the log-witness cross-check (TEST_SPEC section 4): replay the
// committed log through the checker's model. Every definite operation found
// in the log must have seen exactly the output the replay gives at its
// position, every acknowledged write must be in the log, and if write A
// returned before write B was invoked, A sits earlier in the log.
func (k *kvState) witness(canon []raft.Entry) string {
	bySQ := map[sq]*kvRecord{}
	for _, r := range k.records {
		bySQ[r.sq] = r
	}
	state := map[string]check.Item{}
	pos := map[*kvRecord]int{}
	for _, e := range canon {
		if e.Type != raft.EntryNormal {
			continue
		}
		c, err := kv.Decode(e.Data)
		if err != nil || c.Session == 0 {
			continue
		}
		r := bySQ[sq{c.Session, c.Seq}]
		if r == nil || pos[r] != 0 {
			continue // registration, or a duplicate (deduplicated in the real store)
		}
		pos[r] = int(e.Index)
		out, next := check.Apply(state[r.in.Key], r.in)
		state[r.in.Key] = next
		if r.definite && !sameOutput(r.in, out, r.out) {
			return fmt.Sprintf("log witness: %s at index %d saw %s, the log replay gives %s",
				r.in, e.Index, check.Describe(r.in, r.out), check.Describe(r.in, out))
		}
	}
	var writes []*kvRecord
	for _, r := range k.records {
		if r.definite && r.in.Kind.IsWrite() {
			if pos[r] == 0 {
				return fmt.Sprintf("log witness: acknowledged %s (session %d seq %d) is not in the committed log", r.in, r.sq.session, r.sq.seq)
			}
			writes = append(writes, r)
		}
	}
	// Real-time order: sweep writes by call time, keeping the furthest log
	// position among writes that had already returned.
	byRet := slices.Clone(writes)
	slices.SortFunc(byRet, func(a, b *kvRecord) int { return a.ret - b.ret })
	byCall := slices.Clone(writes)
	slices.SortFunc(byCall, func(a, b *kvRecord) int { return a.call - b.call })
	j, maxPos := 0, 0
	var maxRec *kvRecord
	for _, b := range byCall {
		for j < len(byRet) && byRet[j].ret < b.call {
			if pos[byRet[j]] > maxPos {
				maxPos, maxRec = pos[byRet[j]], byRet[j]
			}
			j++
		}
		if maxPos > pos[b] {
			return fmt.Sprintf("log witness: %s returned before %s was invoked, but sits later in the log (%d > %d)",
				maxRec.in, b.in, maxPos, pos[b])
		}
	}
	return ""
}

func sameOutput(in check.Input, a, b check.Output) bool {
	if in.Kind == check.OpGet {
		return a.Found == b.Found && (!a.Found || a.Value == b.Value)
	}
	if a.OK != b.OK {
		return false
	}
	if (in.Kind == check.OpDebit || in.Kind == check.OpCredit) && a.OK {
		return a.Value == b.Value
	}
	return true
}
