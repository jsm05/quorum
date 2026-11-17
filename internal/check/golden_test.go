package check

import (
	"testing"
	"time"
)

// end is the return time used for operations whose outcome is unknown: later
// than anything else in these small histories.
const end = 1000

// h builds one operation for a hand-written history.
func h(client int, call, ret int64, in Input, out Output) Op {
	return Op{Client: client, Input: in, Output: out, Call: call, Return: ret}
}

func get(k string) Input          { return Input{Kind: OpGet, Key: k} }
func put(k string, v int64) Input { return Input{Kind: OpPut, Key: k, Value: v} }
func pia(k string, v int64) Input { return Input{Kind: OpPutIfAbsent, Key: k, Value: v} }
func cas(k string, old, v int64) Input {
	return Input{Kind: OpCas, Key: k, Old: old, Value: v}
}
func debit(k string, n int64) Input { return Input{Kind: OpDebit, Key: k, Value: n} }
func del(k string) Input            { return Input{Kind: OpDelete, Key: k} }

var (
	oOK      = Output{OK: true}
	oFailed  = Output{OK: false}
	oUnknown = Output{Unknown: true}
)

func oFound(v int64) Output { return Output{Found: true, Value: v} }
func oOKVal(v int64) Output { return Output{OK: true, Value: v} }

var oNotFound = Output{}

// TestGoldenHistories is T1.1: small histories written by hand, each with a
// known verdict. If the checker gets one of these wrong, nothing built on top
// of it can be trusted.
func TestGoldenHistories(t *testing.T) {
	tests := []struct {
		name    string
		history []Op
		want    Verdict
	}{
		{
			name: "sequential put then get of the same value",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, 3, get("x"), oFound(1)),
			},
			want: Ok,
		},
		{
			name: "get returns the old value after a put has completed",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, 3, put("x", 2), oOK),
				h(1, 4, 5, get("x"), oFound(1)),
			},
			want: Illegal,
		},
		{
			name: "get concurrent with a put may return the old value",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, 6, put("x", 2), oOK),
				h(1, 3, 5, get("x"), oFound(1)),
			},
			want: Ok,
		},
		{
			name: "get concurrent with a put may return the new value",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, 6, put("x", 2), oOK),
				h(1, 3, 5, get("x"), oFound(2)),
			},
			want: Ok,
		},
		{
			name: "get returns a value nobody wrote",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(1, 2, 3, get("x"), oFound(99)),
			},
			want: Illegal,
		},
		{
			name: "two cas from the same old value both succeed",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, 5, cas("x", 1, 2), oOK),
				h(1, 3, 6, cas("x", 1, 3), oOK),
			},
			want: Illegal,
		},
		{
			name: "balance 5, two concurrent debits of 3 both succeed",
			history: []Op{
				h(0, 0, 1, put("acct", 5), oOK),
				h(0, 2, 5, debit("acct", 3), oOKVal(2)),
				h(1, 3, 6, debit("acct", 3), oOKVal(-1)),
			},
			want: Illegal,
		},
		{
			name: "balance 5, two concurrent debits of 3, one fails",
			history: []Op{
				h(0, 0, 1, put("acct", 5), oOK),
				h(0, 2, 5, debit("acct", 3), oOKVal(2)),
				h(1, 3, 6, debit("acct", 3), oFailed),
			},
			want: Ok,
		},
		{
			name: "two concurrent putIfAbsent on an absent key both succeed",
			history: []Op{
				h(0, 0, 3, pia("x", 1), oOK),
				h(1, 1, 4, pia("x", 2), oOK),
			},
			want: Illegal,
		},
		{
			name: "putIfAbsent fails on a key that was provably absent",
			history: []Op{
				h(0, 0, 1, get("x"), oNotFound),
				h(0, 2, 3, pia("x", 1), oFailed),
			},
			want: Illegal,
		},
		{
			name: "unknown-outcome put, a later get sees it",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, end, put("x", 7), oUnknown),
				h(1, 5, 6, get("x"), oFound(7)),
			},
			want: Ok,
		},
		{
			name: "unknown-outcome put, no get ever sees it",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, end, put("x", 7), oUnknown),
				h(1, 5, 6, get("x"), oFound(1)),
			},
			want: Ok,
		},
		{
			name: "unknown-outcome put is seen, then the old value again with no write between",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, end, put("x", 7), oUnknown),
				h(1, 3, 4, get("x"), oFound(7)),
				h(1, 5, 6, get("x"), oFound(1)),
			},
			want: Illegal,
		},
		{
			name: "non-overlapping operations on different keys",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(1, 2, 3, put("y", 2), oOK),
				h(1, 4, 5, get("y"), oFound(2)),
				h(0, 6, 7, get("x"), oFound(1)),
			},
			want: Ok,
		},
		{
			name: "get concurrent with a delete returns found",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, 5, del("x"), oOK),
				h(1, 3, 4, get("x"), oFound(1)),
			},
			want: Ok,
		},
		{
			name: "get concurrent with a delete returns not found",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, 5, del("x"), oOK),
				h(1, 3, 4, get("x"), oNotFound),
			},
			want: Ok,
		},
		{
			name: "get after a completed delete still finds the item",
			history: []Op{
				h(0, 0, 1, put("x", 1), oOK),
				h(0, 2, 3, del("x"), oOK),
				h(1, 4, 5, get("x"), oFound(1)),
			},
			want: Illegal,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := Check(tc.history, 5*time.Second)
			if got.Verdict != tc.want {
				t.Fatalf("verdict = %s, want %s", got.Verdict, tc.want)
			}
		})
	}
}
