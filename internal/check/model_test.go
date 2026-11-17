package check

import "testing"

// TestStep is T1.4: the model's step function for every operation kind,
// from an absent item and from a present one, with outputs that are and are
// not possible.
func TestStep(t *testing.T) {
	absent := Item{}
	has := func(v int64) Item { return Item{Exists: true, V: v} }

	ok := Output{OK: true}
	failed := Output{OK: false}
	okWith := func(v int64) Output { return Output{OK: true, Value: v} }
	found := func(v int64) Output { return Output{Found: true, Value: v} }
	notFound := Output{}
	unknown := Output{Unknown: true}

	get := Input{Kind: OpGet, Key: "k"}
	put7 := Input{Kind: OpPut, Key: "k", Value: 7}
	pia7 := Input{Kind: OpPutIfAbsent, Key: "k", Value: 7}
	cas5to9 := Input{Kind: OpCas, Key: "k", Old: 5, Value: 9}
	debit3 := Input{Kind: OpDebit, Key: "k", Value: 3}
	debit9 := Input{Kind: OpDebit, Key: "k", Value: 9}
	credit4 := Input{Kind: OpCredit, Key: "k", Value: 4}
	del := Input{Kind: OpDelete, Key: "k"}
	delIf := Input{Kind: OpDeleteIfExists, Key: "k"}

	tests := []struct {
		name   string
		state  Item
		in     Input
		out    Output
		wantOK bool
		want   Item // only checked when wantOK
	}{
		{"get absent, not found", absent, get, notFound, true, absent},
		{"get absent, found", absent, get, found(5), false, Item{}},
		{"get present, right value", has(5), get, found(5), true, has(5)},
		{"get present, wrong value", has(5), get, found(6), false, Item{}},
		{"get present, not found", has(5), get, notFound, false, Item{}},

		{"put on absent", absent, put7, ok, true, has(7)},
		{"put on present", has(5), put7, ok, true, has(7)},
		{"put reports failure", has(5), put7, failed, false, Item{}},

		{"putIfAbsent on absent, ok", absent, pia7, ok, true, has(7)},
		{"putIfAbsent on absent, failed", absent, pia7, failed, false, Item{}},
		{"putIfAbsent on present, failed", has(5), pia7, failed, true, has(5)},
		{"putIfAbsent on present, ok", has(5), pia7, ok, false, Item{}},

		{"cas match, ok", has(5), cas5to9, ok, true, has(9)},
		{"cas match, failed", has(5), cas5to9, failed, false, Item{}},
		{"cas mismatch, failed", has(6), cas5to9, failed, true, has(6)},
		{"cas mismatch, ok", has(6), cas5to9, ok, false, Item{}},
		{"cas absent, failed", absent, cas5to9, failed, true, absent},
		{"cas absent, ok", absent, cas5to9, ok, false, Item{}},

		{"debit enough, ok with new value", has(5), debit3, okWith(2), true, has(2)},
		{"debit enough, ok with wrong value", has(5), debit3, okWith(3), false, Item{}},
		{"debit enough, failed", has(5), debit3, failed, false, Item{}},
		{"debit exactly enough", has(3), debit3, okWith(0), true, has(0)},
		{"debit not enough, failed", has(2), debit3, failed, true, has(2)},
		{"debit not enough, ok", has(2), debit3, okWith(-1), false, Item{}},
		{"debit absent, failed", absent, debit3, failed, true, absent},
		{"debit absent, ok", absent, debit3, okWith(-3), false, Item{}},

		{"credit present", has(5), credit4, okWith(9), true, has(9)},
		{"credit absent starts from 0", absent, credit4, okWith(4), true, has(4)},
		{"credit wrong value", has(5), credit4, okWith(8), false, Item{}},
		{"credit reports failure", has(5), credit4, failed, false, Item{}},

		{"delete present", has(5), del, ok, true, absent},
		{"delete absent", absent, del, ok, true, absent},
		{"delete reports failure", has(5), del, failed, false, Item{}},

		{"deleteIfExists present, ok", has(5), delIf, ok, true, absent},
		{"deleteIfExists present, failed", has(5), delIf, failed, false, Item{}},
		{"deleteIfExists absent, failed", absent, delIf, failed, true, absent},
		{"deleteIfExists absent, ok", absent, delIf, ok, false, Item{}},

		// Unknown outcome: always possible. The effect is applied if the
		// condition holds in the state where the checker places the op.
		{"unknown put", absent, put7, unknown, true, has(7)},
		{"unknown putIfAbsent, condition false", has(5), pia7, unknown, true, has(5)},
		{"unknown putIfAbsent, condition true", absent, pia7, unknown, true, has(7)},
		{"unknown debit, enough", has(5), debit3, unknown, true, has(2)},
		{"unknown debit, not enough", has(5), debit9, unknown, true, has(5)},
		{"unknown credit", absent, credit4, unknown, true, has(4)},
		{"unknown delete", has(5), del, unknown, true, absent},
		{"unknown get changes nothing", has(5), get, unknown, true, has(5)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotOK, got := Step(tc.state, tc.in, tc.out)
			if gotOK != tc.wantOK {
				t.Fatalf("Step(%+v, %s, %+v) ok = %v, want %v", tc.state, tc.in, tc.out, gotOK, tc.wantOK)
			}
			if tc.wantOK && got != tc.want {
				t.Fatalf("Step(%+v, %s, %+v) state = %+v, want %+v", tc.state, tc.in, tc.out, got, tc.want)
			}
		})
	}
}
