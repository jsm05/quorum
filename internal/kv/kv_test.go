package kv

import (
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
)

// Condition helpers.
func exists(a string) Cond    { return Cond{Op: CondExists, Attr: a} }
func notExists(a string) Cond { return Cond{Op: CondNotExists, Attr: a} }
func cmp(a string, op CmpOp, v Value) Cond {
	return Cond{Op: CondCmp, Attr: a, Cmp: op, Value: &v}
}
func and(cs ...Cond) Cond { return Cond{Op: CondAnd, Args: cs} }
func or(cs ...Cond) Cond  { return Cond{Op: CondOr, Args: cs} }
func not(c Cond) Cond     { return Cond{Op: CondNot, Args: []Cond{c}} }

// T5.1: the condition evaluator. A missing attribute or a type mismatch
// makes a comparison false (as in DynamoDB), and NOT turns that into true.
func TestEval(t *testing.T) {
	acct := Item{"balance": N(100), "owner": S("ana"), "frozen": Bool(false), "tier": S("gold")}
	// 30 NOTs around exists(balance): 31 levels deep, just under the limit
	// of 32, and true (an even number of NOTs).
	deep := Cond{Op: CondExists, Attr: "balance"}
	for i := 0; i < MaxCondDepth-2; i++ {
		deep = not(deep)
	}

	tests := []struct {
		name    string
		c       Cond
		it      Item
		exists  bool
		want    bool
		wantErr bool
	}{
		// exists / not_exists
		{"exists present", exists("balance"), acct, true, true, false},
		{"exists missing attr", exists("nope"), acct, true, false, false},
		{"exists on missing item", exists("balance"), nil, false, false, false},
		{"not_exists missing attr", notExists("nope"), acct, true, true, false},
		{"not_exists present", notExists("balance"), acct, true, false, false},
		{"not_exists on missing item", notExists("balance"), nil, false, true, false},
		// numbers
		{"N = equal", cmp("balance", CmpEq, N(100)), acct, true, true, false},
		{"N = different", cmp("balance", CmpEq, N(99)), acct, true, false, false},
		{"N <> different", cmp("balance", CmpNe, N(99)), acct, true, true, false},
		{"N <> equal", cmp("balance", CmpNe, N(100)), acct, true, false, false},
		{"N < true", cmp("balance", CmpLt, N(101)), acct, true, true, false},
		{"N < false", cmp("balance", CmpLt, N(100)), acct, true, false, false},
		{"N <= equal", cmp("balance", CmpLe, N(100)), acct, true, true, false},
		{"N <= false", cmp("balance", CmpLe, N(99)), acct, true, false, false},
		{"N > true", cmp("balance", CmpGt, N(99)), acct, true, true, false},
		{"N > false", cmp("balance", CmpGt, N(100)), acct, true, false, false},
		{"N >= equal", cmp("balance", CmpGe, N(100)), acct, true, true, false},
		{"N >= false", cmp("balance", CmpGe, N(101)), acct, true, false, false},
		{"N negative", cmp("balance", CmpGt, N(-5)), acct, true, true, false},
		// strings
		{"S = equal", cmp("owner", CmpEq, S("ana")), acct, true, true, false},
		{"S = different", cmp("owner", CmpEq, S("bob")), acct, true, false, false},
		{"S <> different", cmp("owner", CmpNe, S("bob")), acct, true, true, false},
		{"S < lexicographic", cmp("owner", CmpLt, S("bob")), acct, true, true, false},
		{"S > lexicographic", cmp("owner", CmpGt, S("aaa")), acct, true, true, false},
		{"S >= equal", cmp("owner", CmpGe, S("ana")), acct, true, true, false},
		{"S <= false", cmp("owner", CmpLe, S("ab")), acct, true, false, false},
		// booleans
		{"BOOL = equal", cmp("frozen", CmpEq, Bool(false)), acct, true, true, false},
		{"BOOL = different", cmp("frozen", CmpEq, Bool(true)), acct, true, false, false},
		{"BOOL <> different", cmp("frozen", CmpNe, Bool(true)), acct, true, true, false},
		{"BOOL < is never true", cmp("frozen", CmpLt, Bool(true)), acct, true, false, false},
		{"BOOL >= is never true", cmp("frozen", CmpGe, Bool(false)), acct, true, false, false},
		// missing attributes and type mismatches
		{"missing attr =", cmp("nope", CmpEq, N(0)), acct, true, false, false},
		{"missing attr <>", cmp("nope", CmpNe, N(0)), acct, true, false, false},
		{"missing attr >=", cmp("nope", CmpGe, N(0)), acct, true, false, false},
		{"missing item >=", cmp("balance", CmpGe, N(0)), nil, false, false, false},
		{"N vs S =", cmp("balance", CmpEq, S("100")), acct, true, false, false},
		{"N vs S <>", cmp("balance", CmpNe, S("100")), acct, true, false, false},
		{"S vs N <", cmp("owner", CmpLt, N(5)), acct, true, false, false},
		{"BOOL vs N =", cmp("frozen", CmpEq, N(0)), acct, true, false, false},
		{"not of missing comparison", not(cmp("nope", CmpGe, N(0))), acct, true, true, false},
		{"not of type mismatch", not(cmp("balance", CmpEq, S("x"))), acct, true, true, false},
		// boolean combinations
		{"and both true", and(exists("balance"), cmp("balance", CmpGe, N(50))), acct, true, true, false},
		{"and one false", and(exists("balance"), cmp("balance", CmpGe, N(500))), acct, true, false, false},
		{"and three", and(exists("owner"), exists("tier"), cmp("frozen", CmpEq, Bool(false))), acct, true, true, false},
		{"or one true", or(cmp("balance", CmpLt, N(0)), cmp("owner", CmpEq, S("ana"))), acct, true, true, false},
		{"or both false", or(cmp("balance", CmpLt, N(0)), notExists("owner")), acct, true, false, false},
		{"not true", not(exists("balance")), acct, true, false, false},
		{"not false", not(exists("nope")), acct, true, true, false},
		{"idempotent insert on missing item", or(notExists("balance"), cmp("balance", CmpGe, N(0))), nil, false, true, false},
		{"nested and/or/not", and(or(notExists("nope"), exists("nope")), not(cmp("tier", CmpEq, S("silver")))), acct, true, true, false},
		{"nested all false", or(and(notExists("owner"), exists("tier")), not(exists("tier"))), acct, true, false, false},
		{"de morgan 1", not(and(exists("nope"), exists("balance"))), acct, true, true, false},
		{"de morgan 2", and(not(exists("nope")), not(notExists("balance"))), acct, true, true, false},
		{"debit guard passes", and(exists("balance"), cmp("balance", CmpGe, N(100))), acct, true, true, false},
		{"debit guard fails", and(exists("balance"), cmp("balance", CmpGe, N(101))), acct, true, false, false},
		{"deep but under the limit", deep, acct, true, true, false},
		// invalid trees
		{"over the depth limit", not(not(deep)), acct, true, false, true},
		{"unknown op", Cond{Op: "xor"}, acct, true, false, true},
		{"cmp without value", Cond{Op: CondCmp, Attr: "balance", Cmp: CmpEq}, acct, true, false, true},
		{"cmp without attr", cmp("", CmpEq, N(1)), acct, true, false, true},
		{"unknown cmp", cmp("balance", "~", N(1)), acct, true, false, true},
		{"not with two args", Cond{Op: CondNot, Args: []Cond{exists("a"), exists("b")}}, acct, true, false, true},
		{"and with no args", Cond{Op: CondAnd}, acct, true, false, true},
		{"exists without attr", Cond{Op: CondExists}, acct, true, false, true},
	}
	if len(tests) < 60 {
		t.Fatalf("only %d cases; TEST_SPEC asks for at least 60", len(tests))
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Eval(&tc.c, tc.it, tc.exists)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if err == nil && got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
	if ok, err := Eval(nil, nil, false); !ok || err != nil {
		t.Fatalf("nil condition: %v, %v; want true, nil", ok, err)
	}
}

// T5.2: update actions.
func TestApplyUpdate(t *testing.T) {
	base := Item{"balance": N(10), "name": S("x"), "flag": Bool(true)}
	tests := []struct {
		name    string
		it      Item
		u       Update
		want    Item
		wantErr error
	}{
		{"set new", base, Update{Set: []SetAction{{"tier", S("gold")}}},
			Item{"balance": N(10), "name": S("x"), "flag": Bool(true), "tier": S("gold")}, nil},
		{"set replaces type", base, Update{Set: []SetAction{{"balance", S("ten")}}},
			Item{"balance": S("ten"), "name": S("x"), "flag": Bool(true)}, nil},
		{"add to number", base, Update{Add: []AddAction{{"balance", -3}}},
			Item{"balance": N(7), "name": S("x"), "flag": Bool(true)}, nil},
		{"add to missing starts at 0", base, Update{Add: []AddAction{{"points", 5}}},
			Item{"balance": N(10), "name": S("x"), "flag": Bool(true), "points": N(5)}, nil},
		{"add on missing item", nil, Update{Add: []AddAction{{"balance", 5}}}, Item{"balance": N(5)}, nil},
		{"remove present", base, Update{Remove: []string{"flag"}}, Item{"balance": N(10), "name": S("x")}, nil},
		{"remove missing is a no-op", base, Update{Remove: []string{"nope"}}, base, nil},
		{"several actions", base, Update{Set: []SetAction{{"name", S("y")}}, Add: []AddAction{{"balance", 1}}, Remove: []string{"flag"}},
			Item{"balance": N(11), "name": S("y")}, nil},
		{"add on a string", base, Update{Add: []AddAction{{"name", 1}}}, nil, ErrType},
		{"add on a bool", base, Update{Add: []AddAction{{"flag", 1}}}, nil, ErrType},
		{"overflow up", Item{"n": N(math.MaxInt64)}, Update{Add: []AddAction{{"n", 1}}}, nil, ErrOverflow},
		{"overflow down", Item{"n": N(math.MinInt64)}, Update{Add: []AddAction{{"n", -1}}}, nil, ErrOverflow},
		{"same attr twice", base, Update{Set: []SetAction{{"balance", N(1)}}, Add: []AddAction{{"balance", 1}}}, nil, ErrInvalid},
		{"empty attr name", base, Update{Set: []SetAction{{"", N(1)}}}, nil, ErrInvalid},
		{"too large", base, Update{Set: []SetAction{{"blob", S(strings.Repeat("x", MaxItemSize))}}}, nil, ErrTooLarge},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := tc.it.Clone()
			got, err := ApplyUpdate(tc.it, tc.u)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if err == nil && !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			if !reflect.DeepEqual(tc.it, before) {
				t.Fatal("ApplyUpdate changed its input")
			}
		})
	}
}

// T5.3: command encoding round trip; unknown versions rejected.
func TestCodec(t *testing.T) {
	c := Command{Kind: CmdUpdate, Session: 7, Seq: 3, Key: "acct#1",
		Update:    &Update{Add: []AddAction{{"balance", -80}}},
		Cond:      &Cond{Op: CondCmp, Attr: "balance", Cmp: CmpGe, Value: &Value{Kind: KindN, N: 80}},
		ReturnNew: true}
	got, err := Decode(Encode(c))
	if err != nil || !reflect.DeepEqual(got, c) {
		t.Fatalf("round trip: %+v, %v", got, err)
	}
	b := Encode(c)
	b[0] = 99
	if _, err := Decode(b); err == nil {
		t.Fatal("unknown version accepted")
	}
	if _, err := Decode(nil); err == nil {
		t.Fatal("empty command accepted")
	}
}

func FuzzDecode(f *testing.F) {
	f.Add(Encode(Command{Kind: CmdPut, Session: 1, Seq: 1, Key: "k", Item: Item{"v": N(1)}}))
	f.Add([]byte{1, '{', '}'})
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := Decode(b)
		if err != nil {
			return
		}
		// Anything accepted must survive a round trip unchanged and apply
		// without panicking.
		c2, err := Decode(Encode(c))
		if err != nil || !reflect.DeepEqual(c, c2) {
			t.Fatalf("round trip changed %+v into %+v (%v)", c, c2, err)
		}
		NewMemSM(4).Apply(1, b)
	})
}

func put(sess, seq uint64, key string, v int64) []byte {
	return Encode(Command{Kind: CmdPut, Session: sess, Seq: seq, Key: key, Item: Item{"v": N(v)}})
}

func credit(sess, seq uint64, key string, n int64) []byte {
	return Encode(Command{Kind: CmdUpdate, Session: sess, Seq: seq, Key: key,
		Update: &Update{Add: []AddAction{{"v", n}}}, ReturnNew: true})
}

var register = Encode(Command{Kind: CmdRegister})

// T5.4: the session table.
func TestSessions(t *testing.T) {
	m := NewMemSM(DefaultMaxSessions)
	r := m.Apply(1, register)
	if r.Status != StatusOK || r.Session != 1 {
		t.Fatalf("register: %+v, want session 1 (its log index)", r)
	}
	first := m.Apply(2, credit(1, 1, "k", 5))
	if !first.Fresh || first.Item["v"].N != 5 {
		t.Fatalf("first apply: %+v", first)
	}
	// Same seq again (a retry): the stored result, nothing applied.
	again := m.Apply(3, credit(1, 1, "k", 5))
	if again.Fresh || again.Item["v"].N != 5 {
		t.Fatalf("retry: %+v, want the stored result with v=5", again)
	}
	if it, _ := m.Get("k"); it["v"].N != 5 {
		t.Fatalf("after retry v = %d, want 5 (applied once)", it["v"].N)
	}
	// Next seq: applied.
	if r := m.Apply(4, credit(1, 2, "k", 1)); !r.Fresh || r.Item["v"].N != 6 {
		t.Fatalf("next seq: %+v", r)
	}
	// Lower seq: rejected as stale.
	if r := m.Apply(5, credit(1, 1, "k", 1)); r.Status != StatusStale {
		t.Fatalf("lower seq: %+v, want Stale", r)
	}
	// Unknown session: rejected, never applied silently.
	if r := m.Apply(6, credit(42, 1, "k", 1)); r.Status != StatusSessionExpired {
		t.Fatalf("unknown session: %+v, want SessionExpired", r)
	}
	if it, _ := m.Get("k"); it["v"].N != 6 {
		t.Fatalf("v = %d, want 6", it["v"].N)
	}
}

func TestSessionEvictionIsLRUByIndex(t *testing.T) {
	m := NewMemSM(2)
	m.Apply(1, register)          // session 1
	m.Apply(2, register)          // session 2
	m.Apply(3, put(1, 1, "a", 1)) // session 1 used at 3: session 2 is now oldest
	m.Apply(4, register)          // session 4 evicts session 2
	if m.Sessions() != 2 {
		t.Fatalf("%d sessions, want 2", m.Sessions())
	}
	if r := m.Apply(5, put(2, 1, "b", 1)); r.Status != StatusSessionExpired {
		t.Fatalf("evicted session: %+v, want SessionExpired", r)
	}
	if r := m.Apply(6, put(1, 2, "a", 2)); r.Status != StatusOK {
		t.Fatalf("kept session: %+v", r)
	}
}

func TestConditionalWrites(t *testing.T) {
	m := NewMemSM(DefaultMaxSessions)
	m.Apply(1, register)
	insert := func(seq uint64, idx uint64) Result {
		return m.Apply(idx, Encode(Command{Kind: CmdPut, Session: 1, Seq: seq, Key: "k",
			Item: Item{"v": N(int64(seq))}, Cond: &Cond{Op: CondNotExists, Attr: "v"}}))
	}
	if r := insert(1, 2); r.Status != StatusOK {
		t.Fatalf("first insert: %+v", r)
	}
	if r := insert(2, 3); r.Status != StatusConditionFailed {
		t.Fatalf("second insert: %+v, want ConditionFailed", r)
	}
	// Invalid update: no change, stored in the session like any result.
	bad := Encode(Command{Kind: CmdUpdate, Session: 1, Seq: 3, Key: "k",
		Update: &Update{Set: []SetAction{{"v", N(1)}}, Remove: []string{"v"}}})
	if r := m.Apply(4, bad); r.Status != StatusInvalid {
		t.Fatalf("invalid update: %+v", r)
	}
	if it, _ := m.Get("k"); it["v"].N != 1 {
		t.Fatalf("v = %d after invalid update, want 1", it["v"].N)
	}
	del := Encode(Command{Kind: CmdDelete, Session: 1, Seq: 4, Key: "k", Cond: &Cond{Op: CondExists, Attr: "v"}})
	if r := m.Apply(5, del); r.Status != StatusOK {
		t.Fatalf("delete: %+v", r)
	}
	if _, ok := m.Get("k"); ok {
		t.Fatal("item still there after delete")
	}
}

// T5.5: the same log applied to two fresh state machines gives the same
// results and the same state hash, every time.
func TestApplyIsDeterministic(t *testing.T) {
	for run := 0; run < 100; run++ {
		rng := rand.New(rand.NewPCG(uint64(run), 1))
		log := [][]byte{register, register}
		for i := 0; i < 200; i++ {
			sess := uint64(1 + rng.IntN(2))
			key := []string{"a", "b", "c"}[rng.IntN(3)]
			if rng.IntN(2) == 0 {
				log = append(log, put(sess, uint64(i+1), key, rng.Int64N(100)))
			} else {
				log = append(log, credit(sess, uint64(i+1), key, rng.Int64N(10)))
			}
		}
		a, b := NewMemSM(10), NewMemSM(10)
		for i, cmd := range log {
			ra, rb := a.Apply(uint64(i+1), cmd), b.Apply(uint64(i+1), cmd)
			if !reflect.DeepEqual(ra, rb) {
				t.Fatalf("run %d entry %d: results differ: %+v vs %+v", run, i, ra, rb)
			}
		}
		if a.Hash() != b.Hash() {
			t.Fatalf("run %d: state hashes differ", run)
		}
	}
}

// T6.1: Restore(Snapshot()) gives back the same state, sessions included,
// and the restored copy keeps deduplicating retries.
func TestSnapshotRestore(t *testing.T) {
	m := NewMemSM(10)
	m.Apply(1, register)
	m.Apply(2, credit(1, 1, "a", 5))
	m.Apply(3, put(1, 2, "b", 9))
	snap := m.Snapshot()

	r := NewMemSM(99)
	if err := r.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if r.Hash() != m.Hash() || r.Applied() != 3 || r.Sessions() != 1 {
		t.Fatalf("restored: hash equal %v, applied %d, sessions %d", r.Hash() == m.Hash(), r.Applied(), r.Sessions())
	}
	if res := r.Apply(4, put(1, 2, "b", 9)); res.Fresh {
		t.Fatal("a retry after restore was applied again: sessions were not restored")
	}
	if err := r.Restore([]byte("{")); err == nil {
		t.Fatal("garbage snapshot accepted")
	}
}
