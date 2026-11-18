package kv

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"strings"

	"github.com/jsm05/quorum/internal/bugs"
)

// ---- Conditions ----

// Eval reports whether cond holds for an item (exists says whether the item
// exists at all). A nil condition always holds. A comparison on a missing
// attribute, or between different types, is false, as in DynamoDB.
func Eval(c *Cond, it Item, exists bool) (bool, error) {
	if c == nil {
		return true, nil
	}
	return eval(c, it, exists, 1)
}

func eval(c *Cond, it Item, exists bool, depth int) (bool, error) {
	if depth > MaxCondDepth {
		return false, fmt.Errorf("%w: condition nested deeper than %d", ErrInvalid, MaxCondDepth)
	}
	switch c.Op {
	case CondAnd, CondOr:
		if len(c.Args) == 0 {
			return false, fmt.Errorf("%w: %s with no arguments", ErrInvalid, c.Op)
		}
		result := c.Op == CondAnd
		// No short-circuit: an invalid subtree is reported whatever the
		// other arguments say, so validity never depends on the data.
		for i := range c.Args {
			v, err := eval(&c.Args[i], it, exists, depth+1)
			if err != nil {
				return false, err
			}
			if c.Op == CondAnd {
				result = result && v
			} else {
				result = result || v
			}
		}
		return result, nil
	case CondNot:
		if len(c.Args) != 1 {
			return false, fmt.Errorf("%w: not takes one argument, got %d", ErrInvalid, len(c.Args))
		}
		v, err := eval(&c.Args[0], it, exists, depth+1)
		return !v, err
	case CondExists, CondNotExists:
		if c.Attr == "" {
			return false, fmt.Errorf("%w: %s without an attribute", ErrInvalid, c.Op)
		}
		_, ok := it[c.Attr]
		has := exists && ok
		return has == (c.Op == CondExists), nil
	case CondCmp:
		if c.Attr == "" || c.Value == nil {
			return false, fmt.Errorf("%w: comparison needs an attribute and a value", ErrInvalid)
		}
		if !validCmp(c.Cmp) {
			return false, fmt.Errorf("%w: unknown comparison %q", ErrInvalid, c.Cmp)
		}
		v, ok := it[c.Attr]
		if !exists || !ok {
			return false, nil
		}
		return compare(v, *c.Value, c.Cmp), nil
	default:
		return false, fmt.Errorf("%w: unknown condition %q", ErrInvalid, c.Op)
	}
}

func validCmp(op CmpOp) bool {
	switch op {
	case CmpEq, CmpNe, CmpLt, CmpLe, CmpGt, CmpGe:
		return true
	}
	return false
}

// compare applies op to two values. Different types never compare true.
func compare(a, b Value, op CmpOp) bool {
	if a.Kind != b.Kind {
		return false
	}
	var c int
	switch a.Kind {
	case KindN:
		c = cmpInt(a.N, b.N)
	case KindS:
		c = strings.Compare(a.S, b.S)
	case KindBool:
		// Booleans only support = and <>.
		switch op {
		case CmpEq:
			return a.B == b.B
		case CmpNe:
			return a.B != b.B
		}
		return false
	default:
		return false
	}
	switch op {
	case CmpEq:
		return c == 0
	case CmpNe:
		return c != 0
	case CmpLt:
		return c < 0
	case CmpLe:
		return c <= 0
	case CmpGt:
		return c > 0
	case CmpGe:
		return c >= 0
	}
	return false
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// ---- Updates ----

// ApplyUpdate returns the item after an update, or an error and no change.
// The input item is never modified.
func ApplyUpdate(it Item, u Update) (Item, error) {
	seen := map[string]bool{}
	use := func(a string) error {
		if a == "" {
			return fmt.Errorf("%w: empty attribute name", ErrInvalid)
		}
		if seen[a] {
			return fmt.Errorf("%w: attribute %q in more than one action", ErrInvalid, a)
		}
		seen[a] = true
		return nil
	}
	out := it.Clone()
	if out == nil {
		out = Item{}
	}
	for _, a := range u.Remove {
		if err := use(a); err != nil {
			return nil, err
		}
		delete(out, a)
	}
	for _, s := range u.Set {
		if err := use(s.Attr); err != nil {
			return nil, err
		}
		out[s.Attr] = s.Value
	}
	for _, ad := range u.Add {
		if err := use(ad.Attr); err != nil {
			return nil, err
		}
		cur, ok := out[ad.Attr]
		if ok && cur.Kind != KindN {
			return nil, fmt.Errorf("%w: %q", ErrType, ad.Attr)
		}
		base := cur.N // 0 when missing: ADD starts from 0, as in DynamoDB
		if (ad.Delta > 0 && base > math.MaxInt64-ad.Delta) || (ad.Delta < 0 && base < math.MinInt64-ad.Delta) {
			return nil, fmt.Errorf("%w: %q", ErrOverflow, ad.Attr)
		}
		out[ad.Attr] = N(base + ad.Delta)
	}
	if itemSize(out) > MaxItemSize {
		return nil, ErrTooLarge
	}
	return out, nil
}

func itemSize(it Item) int {
	n := 0
	for k, v := range it {
		n += len(k) + 1 + len(v.S) + 8
	}
	return n
}

// ---- Commands ----

const codecVersion = 1

// Encode serialises a command for the log: a version byte, then JSON.
// encoding/json writes map keys in sorted order, so the bytes are the same
// on every node.
func Encode(c Command) []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(fmt.Sprintf("kv: encode %+v: %v", c, err)) // only plain data, cannot fail
	}
	return append([]byte{codecVersion}, b...)
}

// Decode parses a command from the log.
func Decode(b []byte) (Command, error) {
	if len(b) == 0 || b[0] != codecVersion {
		return Command{}, fmt.Errorf("%w: unknown encoding", ErrInvalid)
	}
	var c Command
	if err := json.Unmarshal(b[1:], &c); err != nil {
		return Command{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	normalize(&c)
	return c, nil
}

// normalize makes empty and missing collections the same, so a decoded
// command encodes back to the same command.
func normalize(c *Command) {
	if len(c.Item) == 0 {
		c.Item = nil
	}
	if c.Update != nil {
		if len(c.Update.Set) == 0 {
			c.Update.Set = nil
		}
		if len(c.Update.Add) == 0 {
			c.Update.Add = nil
		}
		if len(c.Update.Remove) == 0 {
			c.Update.Remove = nil
		}
	}
	if c.Cond != nil {
		normalizeCond(c.Cond)
	}
}

func normalizeCond(c *Cond) {
	if len(c.Args) == 0 {
		c.Args = nil
	}
	for i := range c.Args {
		normalizeCond(&c.Args[i])
	}
}

func validate(c Command) error {
	switch c.Kind {
	case CmdRegister:
		return nil
	case CmdGet, CmdPut, CmdUpdate, CmdDelete:
	default:
		return fmt.Errorf("%w: unknown command kind %d", ErrInvalid, c.Kind)
	}
	if c.Key == "" || len(c.Key) > MaxKeyLen {
		return fmt.Errorf("%w: key must be 1 to %d bytes", ErrInvalid, MaxKeyLen)
	}
	switch c.Kind {
	case CmdPut:
		for a := range c.Item {
			if a == "" {
				return fmt.Errorf("%w: empty attribute name", ErrInvalid)
			}
		}
		if itemSize(c.Item) > MaxItemSize {
			return ErrTooLarge
		}
	case CmdUpdate:
		if c.Update == nil {
			return fmt.Errorf("%w: update without actions", ErrInvalid)
		}
	}
	return nil
}

// ---- State machine ----
//
// The command logic (sessions, deduplication, conditions, updates) lives in
// core and is shared by MemSM (items in a map) and LsmSM (items in the LSM
// engine). core sees items only through itemStore.

// itemStore holds the items. get may return the stored item itself;
// callers clone before handing it out.
type itemStore interface {
	get(key string) (Item, bool)
	put(key string, it Item)
	del(key string)
}

type core struct {
	items       itemStore
	sessions    map[uint64]*session
	maxSessions int
	applied     uint64
	touched     []uint64 // sessions changed or evicted by the current Apply (LsmSM persists them)
}

type session struct {
	lastSeq  uint64
	result   Result
	lastUsed uint64 // log index of the last command in this session
}

func newCore(items itemStore, maxSessions int) core {
	if maxSessions <= 0 {
		maxSessions = DefaultMaxSessions
	}
	return core{items: items, sessions: map[uint64]*session{}, maxSessions: maxSessions}
}

// apply applies the command at a log index and returns its result.
func (m *core) apply(index uint64, data []byte) Result {
	m.applied = index
	c, err := Decode(data)
	if err != nil {
		return Result{Status: StatusInvalid, Err: err.Error(), Fresh: true}
	}
	if c.Kind == CmdRegister {
		return m.register(index)
	}

	var sess *session
	if c.Session != 0 {
		sess = m.sessions[c.Session]
		if sess == nil {
			// Never apply a command from an unknown session: it may be a
			// retry of something applied before the session was evicted.
			return Result{Status: StatusSessionExpired}
		}
		sess.lastUsed = index
		m.touched = append(m.touched, c.Session)
		if !bugs.On(bugs.B09) { // B09: no deduplication
			switch {
			case c.Seq == sess.lastSeq:
				r := sess.result
				r.Item = r.Item.Clone()
				r.Fresh = false
				return r // a retry: answer from memory, apply nothing
			case c.Seq < sess.lastSeq:
				return Result{Status: StatusStale}
			}
		}
	}

	r := m.execute(c)
	r.Fresh = true
	if sess != nil {
		sess.lastSeq = c.Seq
		sess.result = r
		sess.result.Item = r.Item.Clone()
	}
	return r
}

// register opens a session whose id is the log index, then evicts the least
// recently used session if over the limit. Both are deterministic.
func (m *core) register(index uint64) Result {
	m.sessions[index] = &session{lastUsed: index}
	m.touched = append(m.touched, index)
	if len(m.sessions) > m.maxSessions {
		var victim uint64
		var oldest uint64 = math.MaxUint64
		for id, s := range m.sessions {
			if s.lastUsed < oldest || (s.lastUsed == oldest && id < victim) {
				victim, oldest = id, s.lastUsed
			}
		}
		delete(m.sessions, victim)
		m.touched = append(m.touched, victim)
	}
	return Result{Status: StatusOK, Session: index, Fresh: true}
}

// execute runs a validated, deduplicated command against the items.
func (m *core) execute(c Command) Result {
	if err := validate(c); err != nil {
		return Result{Status: StatusInvalid, Err: err.Error()}
	}
	cur, exists := m.items.get(c.Key)
	if c.Kind == CmdGet {
		return Result{Status: StatusOK, Found: exists, Item: cur.Clone()}
	}
	// Rule 1 from the package doc: the condition is checked here, at apply
	// time, against the state at this log position.
	ok, err := Eval(c.Cond, cur, exists)
	if err != nil {
		return Result{Status: StatusInvalid, Err: err.Error()}
	}
	if !ok {
		return Result{Status: StatusConditionFailed}
	}
	switch c.Kind {
	case CmdPut:
		it := c.Item.Clone()
		if it == nil {
			it = Item{}
		}
		m.items.put(c.Key, it)
		return Result{Status: StatusOK}
	case CmdUpdate:
		next, err := ApplyUpdate(cur, *c.Update)
		if err != nil {
			return Result{Status: StatusInvalid, Err: err.Error()}
		}
		m.items.put(c.Key, next)
		r := Result{Status: StatusOK}
		if c.ReturnNew {
			r.Item = next.Clone()
		}
		return r
	case CmdDelete:
		m.items.del(c.Key)
		return Result{Status: StatusOK}
	}
	return Result{Status: StatusInvalid, Err: "unreachable"}
}

// Get reads an item from local state. It says nothing about whether the
// state is up to date: linearizable reads are the caller's job.
func (m *core) Get(key string) (Item, bool) {
	it, ok := m.items.get(key)
	return it.Clone(), ok
}

// CondHolds evaluates a condition against local state. Only planted bug
// B10 uses it: conditions belong at apply time.
func (m *core) CondHolds(key string, c *Cond) bool {
	it, ok := m.items.get(key)
	v, err := Eval(c, it, ok)
	return err == nil && v
}

// Preview computes what a command would return against local state,
// without applying it. Only planted bug B03 uses it.
func (m *core) Preview(data []byte) Result {
	c, err := Decode(data)
	if err != nil {
		return Result{Status: StatusInvalid, Err: err.Error()}
	}
	tmp := NewMemSM(1)
	if it, ok := m.items.get(c.Key); ok {
		tmp.store.m[c.Key] = it.Clone()
	}
	return tmp.execute(c)
}

// Applied returns the last index applied.
func (m *core) Applied() uint64 { return m.applied }

// Sessions returns the number of live sessions.
func (m *core) Sessions() int { return len(m.sessions) }

// hashState hashes items (visited in key order by each) and sessions. Two
// replicas that applied the same log have the same hash, whatever stores
// their items.
func hashState(each func(fn func(key string, it Item)), sessions map[uint64]*session) uint64 {
	h := fnv.New64a()
	each(func(k string, it Item) {
		fmt.Fprintf(h, "k%q", k)
		attrs := make([]string, 0, len(it))
		for a := range it {
			attrs = append(attrs, a)
		}
		slices.Sort(attrs)
		for _, a := range attrs {
			v := it[a]
			fmt.Fprintf(h, "a%q%d%q%d%t", a, v.Kind, v.S, v.N, v.B)
		}
	})
	ids := make([]uint64, 0, len(sessions))
	for id := range sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		fmt.Fprintf(h, "s%d:%d", id, sessions[id].lastSeq)
	}
	return h.Sum64()
}

// ---- MemSM ----

// MemSM is the in-memory state machine. It is not safe for use from
// several goroutines; the node driver applies entries one at a time.
type MemSM struct {
	core
	store *mapStore
}

type mapStore struct{ m map[string]Item }

func (s *mapStore) get(k string) (Item, bool) { it, ok := s.m[k]; return it, ok }
func (s *mapStore) put(k string, it Item)     { s.m[k] = it }
func (s *mapStore) del(k string)              { delete(s.m, k) }

// NewMemSM returns an empty state machine keeping at most maxSessions.
func NewMemSM(maxSessions int) *MemSM {
	st := &mapStore{m: map[string]Item{}}
	return &MemSM{core: newCore(st, maxSessions), store: st}
}

// Apply applies the command at a log index and returns its result.
func (m *MemSM) Apply(index uint64, data []byte) Result {
	r := m.apply(index, data)
	m.touched = m.touched[:0]
	return r
}

// Hash returns a deterministic hash of the items and sessions.
func (m *MemSM) Hash() uint64 {
	keys := make([]string, 0, len(m.store.m))
	for k := range m.store.m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return hashState(func(fn func(string, Item)) {
		for _, k := range keys {
			fn(k, m.store.m[k])
		}
	}, m.sessions)
}

// ---- Snapshots (M6) ----

type snapshotFile struct {
	Version     int             `json:"version"`
	Applied     uint64          `json:"applied"`
	MaxSessions int             `json:"max_sessions"`
	Items       map[string]Item `json:"items"`
	Sessions    []snapSession   `json:"sessions"`
}

type snapSession struct {
	ID       uint64 `json:"id"`
	LastSeq  uint64 `json:"last_seq"`
	LastUsed uint64 `json:"last_used"`
	Result   Result `json:"result"`
}

// encodeSnapshot serialises a whole state. The session table is part of it:
// without it, a retry arriving after a restart from this snapshot would be
// applied a second time (planted bug B11).
func encodeSnapshot(applied uint64, maxSessions int, items map[string]Item, sessions map[uint64]*session) []byte {
	f := snapshotFile{Version: 1, Applied: applied, MaxSessions: maxSessions, Items: items}
	if !bugs.On(bugs.B11) { // B11: leave the sessions out
		ids := make([]uint64, 0, len(sessions))
		for id := range sessions {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			s := sessions[id]
			f.Sessions = append(f.Sessions, snapSession{ID: id, LastSeq: s.lastSeq, LastUsed: s.lastUsed, Result: s.result})
		}
	}
	b, err := json.Marshal(f)
	if err != nil {
		panic(fmt.Sprintf("kv: snapshot: %v", err))
	}
	return b
}

func decodeSnapshot(b []byte) (snapshotFile, map[uint64]*session, error) {
	var f snapshotFile
	if err := json.Unmarshal(b, &f); err != nil {
		return f, nil, fmt.Errorf("kv: restore: %w", err)
	}
	if f.Version != 1 {
		return f, nil, fmt.Errorf("kv: restore: unknown snapshot version %d", f.Version)
	}
	if f.Items == nil {
		f.Items = map[string]Item{}
	}
	sessions := map[uint64]*session{}
	for _, s := range f.Sessions {
		sessions[s.ID] = &session{lastSeq: s.LastSeq, lastUsed: s.LastUsed, result: s.Result}
	}
	return f, sessions, nil
}

// Snapshot serialises the whole state at the last applied index.
func (m *MemSM) Snapshot() []byte {
	return encodeSnapshot(m.applied, m.maxSessions, m.store.m, m.sessions)
}

// Restore replaces the whole state with a snapshot.
func (m *MemSM) Restore(b []byte) error {
	f, sessions, err := decodeSnapshot(b)
	if err != nil {
		return err
	}
	m.applied, m.maxSessions, m.store.m, m.sessions = f.Applied, f.MaxSessions, f.Items, sessions
	return nil
}
