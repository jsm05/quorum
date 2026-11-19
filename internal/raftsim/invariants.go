package raftsim

import (
	"fmt"
	"time"

	"github.com/jsm05/quorum/internal/kv"
	"github.com/jsm05/quorum/internal/node"
	"github.com/jsm05/quorum/internal/raft"
)

// invariants checks Raft's safety properties (TEST_SPEC section 2) as the
// run goes. The first violation halts the world.
type invariants struct {
	run *Run

	leaderOf    map[uint64]raft.ID  // INV-1: who led each term
	votedFor    map[voteKey]raft.ID // INV-6: whom each node voted for, per term
	maxSentTerm []uint64            // INV-6: highest own term each node has put in a message
	views       []view              // INV-6: last status seen, per incarnation

	canon []raft.Entry // INV-5: the first entry any node applied at each index
	// Entries applied past a hole in canon, and restores past its end. A
	// node can come back from a crash with its engine at index i although
	// nobody reported applying i: it applied i, the engine made i durable,
	// and the crash came before the driver told the observer. Entry i was
	// committed (only committed entries are applied), so this is legal;
	// the checks wait until another node applies i.
	future     map[int]appliedEntry
	pending    []pendingRestore
	shadow     *kv.MemSM // INV-11: the canonical log replayed in one place
	shadowHash []uint64  // state hash after each canonical index
	restores   int
	installs   int
	snapshots  int
	maxLogLen  uint64
	canonTerm  []uint64     // highest term in the cluster when each canon entry was first applied
	leaders    []leaderView // INV-2: each node's log while it leads
	events     int

	leaderChanges int
	lastLeadTerm  uint64
	maxTerm       uint64
	firstLeader   time.Duration
	liveAt        time.Duration // when a stable leader was seen after the final heal (-1: not yet)

	violation string
	stuck     string
	unknown   bool
}

type appliedEntry struct {
	id raft.ID
	e  raft.Entry
	r  kv.Result
}

type pendingRestore struct {
	id    raft.ID
	index uint64
	hash  uint64
}

type voteKey struct {
	node raft.ID
	term uint64
}

type view struct {
	n  *node.Node // which incarnation this view belongs to
	st raft.Status
}

type leaderView struct {
	n        *node.Node
	term     uint64
	last     uint64
	lastTerm uint64
}

func newInvariants(r *Run) *invariants {
	return &invariants{
		run:         r,
		leaderOf:    map[uint64]raft.ID{},
		votedFor:    map[voteKey]raft.ID{},
		maxSentTerm: make([]uint64, r.Cfg.Servers),
		views:       make([]view, r.Cfg.Servers),
		leaders:     make([]leaderView, r.Cfg.Servers),
		shadow:      kv.NewMemSM(r.Cfg.Node.MaxSessions),
		future:      map[int]appliedEntry{},
		firstLeader: -1,
		liveAt:      -1,
	}
}

func (iv *invariants) fail(msg string) {
	if iv.violation == "" {
		iv.violation = fmt.Sprintf("t=%s: %s", iv.run.World.Now(), msg)
		iv.run.World.Halt()
	}
}

// afterEvent runs after every simulator event. It only reads state.
func (iv *invariants) afterEvent() {
	if iv.violation != "" {
		return
	}
	r := iv.run
	for _, id := range r.ids {
		n := r.Node(id)
		v := &iv.views[id]
		if n == nil {
			v.n = nil
			continue
		}
		st := n.Status()
		if v.n == n && st.SnapIndex > v.st.SnapIndex {
			iv.snapshots++
		}
		if l := st.LastIndex - st.SnapIndex; l > iv.maxLogLen {
			iv.maxLogLen = l
		}
		iv.checkMonotonic(id, n, v, st)
		v.n, v.st = n, st
		if st.Term > iv.maxTerm {
			iv.maxTerm = st.Term
		}
		if st.Role == raft.Leader {
			iv.checkLeader(id, n, st)
		} else {
			iv.leaders[id].n = nil
		}
	}
	iv.events++
	if iv.events%2000 == 0 {
		iv.checkLogMatching()
	}
	iv.checkLiveness()
}

// INV-6: within one incarnation, term, commit and applied never go back.
// Commit and applied are volatile in Raft (paper Figure 2), so after a
// restart they may start lower; the term may not drop below any term the
// node already put in a message, because that term was persisted first.
func (iv *invariants) checkMonotonic(id raft.ID, n *node.Node, v *view, st raft.Status) {
	if v.n == n {
		switch {
		case st.Term < v.st.Term:
			iv.fail(fmt.Sprintf("INV-6: node %d term went %d -> %d", id, v.st.Term, st.Term))
		case st.Commit < v.st.Commit:
			iv.fail(fmt.Sprintf("INV-6: node %d commit went %d -> %d", id, v.st.Commit, st.Commit))
		case st.Applied < v.st.Applied:
			iv.fail(fmt.Sprintf("INV-6: node %d applied went %d -> %d", id, v.st.Applied, st.Applied))
		}
		return
	}
	if st.Term < iv.maxSentTerm[id] {
		iv.fail(fmt.Sprintf("INV-6: node %d restarted at term %d after sending messages in term %d", id, st.Term, iv.maxSentTerm[id]))
	}
}

// INV-1: at most one leader per term. Also INV-2 and INV-4 for leaders.
func (iv *invariants) checkLeader(id raft.ID, n *node.Node, st raft.Status) {
	other, seen := iv.leaderOf[st.Term]
	if seen && other != id {
		iv.fail(fmt.Sprintf("INV-1: nodes %d and %d both led term %d", other, id, st.Term))
		return
	}
	if !seen {
		iv.leaderOf[st.Term] = id
		iv.checkLeaderCompleteness(id, n, st.Term)
	}
	iv.checkAppendOnly(id, n, st)
	if st.Term > iv.lastLeadTerm {
		iv.lastLeadTerm = st.Term
		iv.leaderChanges++
	}
	if iv.firstLeader < 0 {
		iv.firstLeader = iv.run.World.Now()
	}
	// INV-8: a leader never counts itself for more than it has made durable.
	if st.SelfMatch > st.Stabled {
		iv.fail(fmt.Sprintf("INV-8: leader %d counts itself up to %d but only %d is durable", id, st.SelfMatch, st.Stabled))
	}
}

// INV-2: while a node leads a term, its log only grows: its length never
// drops and the entry at its old last index never changes.
func (iv *invariants) checkAppendOnly(id raft.ID, n *node.Node, st raft.Status) {
	lv := &iv.leaders[id]
	if lv.n == n && lv.term == st.Term && lv.last > st.SnapIndex {
		e, ok := n.Entry(lv.last)
		if lv.last > 0 && (st.LastIndex < lv.last || !ok || e.Term != lv.lastTerm) {
			iv.fail(fmt.Sprintf("INV-2: leader %d of term %d changed its log at or before index %d", id, st.Term, lv.last))
			return
		}
	}
	*lv = leaderView{n: n, term: st.Term, last: st.LastIndex, lastTerm: st.LastTerm}
}

// INV-4: a new leader's log holds every entry committed in an earlier term.
// An entry counts as "committed in an earlier term" if the highest term in
// the cluster was below the leader's term when the entry was first applied;
// newer entries are skipped, which keeps the check from ever firing wrongly.
func (iv *invariants) checkLeaderCompleteness(id raft.ID, n *node.Node, term uint64) {
	snap := n.Status().SnapIndex
	for i, c := range iv.canon {
		if iv.canonTerm[i] >= term || uint64(i+1) <= snap {
			continue // newer, or inside its snapshot (INV-11 covers those)
		}
		e, ok := n.Entry(uint64(i + 1))
		if !ok || e.Term != c.Term || string(e.Data) != string(c.Data) {
			iv.fail(fmt.Sprintf("INV-4: new leader %d of term %d is missing committed entry %d (term %d)", id, term, i+1, c.Term))
			return
		}
	}
}

// INV-3: if two logs have an entry with the same index and term, they are
// identical up to that index. Checked every 2,000 events and at the end.
func (iv *invariants) checkLogMatching() {
	r := iv.run
	for a := 0; a < len(r.ids); a++ {
		na := r.Node(raft.ID(a))
		if na == nil {
			continue
		}
		for b := a + 1; b < len(r.ids); b++ {
			nb := r.Node(raft.ID(b))
			if nb == nil {
				continue
			}
			if msg := logsMatch(na, nb); msg != "" {
				iv.fail(fmt.Sprintf("INV-3: nodes %d and %d: %s", a, b, msg))
				return
			}
		}
	}
}

// logsMatch finds the highest index where both logs hold the same term and
// checks that everything up to it is identical.
func logsMatch(a, b *node.Node) string {
	sa, sb := a.Status(), b.Status()
	last := min(sa.LastIndex, sb.LastIndex)
	lo := max(sa.SnapIndex, sb.SnapIndex) // below this one of them has compacted
	anchor := uint64(0)
	for i := last; i > lo; i-- {
		ea, _ := a.Entry(i)
		eb, _ := b.Entry(i)
		if ea.Term == eb.Term {
			anchor = i
			break
		}
	}
	for i := lo + 1; i <= anchor; i++ {
		ea, _ := a.Entry(i)
		eb, _ := b.Entry(i)
		if ea.Term != eb.Term || string(ea.Data) != string(eb.Data) {
			return fmt.Sprintf("both have term %d at index %d but differ at index %d", func() uint64 { e, _ := a.Entry(anchor); return e.Term }(), anchor, i)
		}
	}
	return ""
}

// onSend sees every message a node sends.
func (iv *invariants) onSend(p *proc, m raft.Message) {
	if iv.violation != "" {
		return
	}
	id := p.id
	// Pre-vote messages carry a future term, not the sender's own.
	if m.Type != raft.MsgPreVote && m.Type != raft.MsgPreVoteResp && m.Term > iv.maxSentTerm[id] {
		iv.maxSentTerm[id] = m.Term
	}
	// INV-6: one vote per node per term.
	if m.Type == raft.MsgVoteResp && !m.Reject {
		k := voteKey{id, m.Term}
		if prev, ok := iv.votedFor[k]; ok && prev != m.To {
			iv.fail(fmt.Sprintf("INV-6: node %d voted for both %d and %d in term %d", id, prev, m.To, m.Term))
			return
		}
		iv.votedFor[k] = m.To
	}
	if iv.run.Cfg.CheckPersistOrder && p.n != nil {
		iv.checkPersistOrder(id, p.n.SyncedHardState(), m)
	}
}

// T3.14: nothing is sent that depends on state not yet durable.
func (iv *invariants) checkPersistOrder(id raft.ID, synced raft.HardState, m raft.Message) {
	if m.Type == raft.MsgPreVote || m.Type == raft.MsgPreVoteResp {
		return
	}
	if m.Term > synced.Term {
		iv.fail(fmt.Sprintf("T3.14: node %d sent %v in term %d with only term %d durable", id, m.Type, m.Term, synced.Term))
		return
	}
	if m.Type == raft.MsgVoteResp && !m.Reject && (synced.Term != m.Term || synced.Vote != m.To) {
		iv.fail(fmt.Sprintf("T3.14: node %d sent a vote for %d in term %d before persisting it (durable: %+v)", id, m.To, m.Term, synced))
	}
}

// Applied is called by every node for every entry it applies (node.Observer).
// INV-5: no two nodes apply different entries at the same index.
func (iv *invariants) Applied(id raft.ID, e raft.Entry, r kv.Result) {
	if iv.violation != "" {
		return
	}
	i := int(e.Index)
	same := func(c raft.Entry) bool { return c.Term == e.Term && string(c.Data) == string(e.Data) }
	switch {
	case i <= len(iv.canon):
		if c := iv.canon[i-1]; !same(c) {
			iv.fail(fmt.Sprintf("INV-5: node %d applied term %d %q at index %d, another node applied term %d %q",
				id, e.Term, e.Data, i, c.Term, c.Data))
		}
	case i == len(iv.canon)+1:
		iv.extend(e, r)
		for iv.violation == "" { // entries other nodes applied past the hole just filled
			f, ok := iv.future[len(iv.canon)+1]
			if !ok {
				break
			}
			delete(iv.future, len(iv.canon)+1)
			iv.extend(f.e, f.r)
		}
	default:
		if f, ok := iv.future[i]; ok {
			if !same(f.e) {
				iv.fail(fmt.Sprintf("INV-5: node %d applied term %d %q at index %d, node %d applied term %d %q",
					id, e.Term, e.Data, i, f.id, f.e.Term, f.e.Data))
			}
			return
		}
		iv.future[i] = appliedEntry{id, e, r}
	}
}

// extend appends the next canonical entry and runs the checks that hang
// off the canonical log.
func (iv *invariants) extend(e raft.Entry, r kv.Result) {
	iv.canon = append(iv.canon, e)
	iv.canonTerm = append(iv.canonTerm, iv.maxTerm)
	if e.Type == raft.EntryNormal {
		iv.shadow.Apply(e.Index, e.Data)
	}
	iv.shadowHash = append(iv.shadowHash, iv.shadow.Hash())
	if k := iv.run.kv; k != nil {
		if msg := k.onCanonicalApply(e, r); msg != "" {
			iv.fail(msg)
		}
	}
	// INV-11 checks that were waiting for this index.
	kept := iv.pending[:0]
	for _, p := range iv.pending {
		if int(p.index) == len(iv.shadowHash) {
			iv.checkRestore(p.id, p.index, p.hash)
		} else {
			kept = append(kept, p)
		}
	}
	iv.pending = kept
}

// Restored is called when a node's state machine is replaced by a snapshot
// (node.Observer). INV-11: that state must equal the state from replaying
// the canonical log up to the snapshot's index.
func (iv *invariants) Restored(id raft.ID, index uint64, hash uint64, installed bool) {
	iv.restores++
	if installed {
		iv.installs++
	}
	if iv.violation != "" || index == 0 {
		return
	}
	if int(index) > len(iv.shadowHash) {
		iv.pending = append(iv.pending, pendingRestore{id, index, hash}) // checked once someone applies up to index
		return
	}
	iv.checkRestore(id, index, hash)
}

func (iv *invariants) checkRestore(id raft.ID, index, hash uint64) {
	if want := iv.shadowHash[index-1]; hash != want {
		iv.fail(fmt.Sprintf("INV-11: node %d restored a snapshot at %d whose state differs from replaying the log", id, index))
	}
}

// checkLiveness looks for a stable leader after the final heal: one leader,
// and every running node on its term, following it.
func (iv *invariants) checkLiveness() {
	r := iv.run
	now := r.World.Now()
	if iv.liveAt >= 0 || now < r.Cfg.FaultTime {
		return
	}
	lead := r.Leader()
	if lead == raft.None {
		return
	}
	term := r.Node(lead).Status().Term
	for _, id := range r.ids {
		n := r.Node(id)
		if n == nil {
			return
		}
		if st := n.Status(); st.Term != term || st.Lead != lead {
			return
		}
	}
	iv.liveAt = now
}

// finish runs the end-of-run checks.
func (iv *invariants) finish(r *Run, end time.Duration) {
	if iv.violation != "" {
		return
	}
	iv.checkLogMatching()
	if iv.violation != "" {
		return
	}
	// Every converged run fills the holes; anything still waiting means a
	// node holds state no other node ever reached.
	if len(iv.pending) > 0 {
		p := iv.pending[0]
		iv.fail(fmt.Sprintf("INV-11: node %d restored state at %d, beyond anything any node applied by the end (%d)", p.id, p.index, len(iv.shadowHash)))
		return
	}
	if len(iv.future) > 0 {
		iv.fail(fmt.Sprintf("INV-5: %d entries were applied past index %d, which no node applied by the end", len(iv.future), len(iv.canon)+1))
		return
	}
	deadline := r.Cfg.FaultTime + r.Cfg.LeaderWithin
	if iv.liveAt < 0 || iv.liveAt > deadline {
		iv.stuck = fmt.Sprintf("no stable leader within %s of the final heal", r.Cfg.LeaderWithin)
		return
	}
	if end >= r.Cfg.FaultTime+r.Cfg.ConvergeWithin {
		iv.checkConvergence()
	}
}

// INV-7 and INV-10, after quiesce: every node has every entry anyone
// applied, and all nodes agree on commit, applied and state.
func (iv *invariants) checkConvergence() {
	r := iv.run
	var ref *node.Node
	var refSt raft.Status
	for _, id := range r.ids {
		n := r.Node(id)
		if n == nil {
			iv.stuck = fmt.Sprintf("INV-10: node %d is not running at the end", id)
			return
		}
		st := n.Status()
		for i, c := range iv.canon {
			if uint64(i+1) <= st.SnapIndex {
				continue // compacted into its snapshot, checked by INV-11
			}
			e, ok := n.Entry(uint64(i + 1))
			if !ok || e.Term != c.Term || string(e.Data) != string(c.Data) {
				iv.fail(fmt.Sprintf("INV-7: node %d is missing applied entry %d (term %d) at the end", id, i+1, c.Term))
				return
			}
		}
		if st.Applied != st.Commit {
			iv.stuck = fmt.Sprintf("INV-10: node %d applied %d of %d committed", id, st.Applied, st.Commit)
			return
		}
		if ref == nil {
			ref, refSt = n, st
			continue
		}
		if st.Commit != refSt.Commit || n.StateHash() != ref.StateHash() {
			iv.stuck = fmt.Sprintf("INV-10: node %d (commit %d) and node %d (commit %d) did not converge",
				id, st.Commit, refSt.ID, refSt.Commit)
			return
		}
	}
}
