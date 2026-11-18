package client

import (
	"reflect"
	"strings"
	"testing"
)

func cmpc(attr, op string, v AttrValue) Cond {
	return Cond{Cmp: &CmpCond{Attr: attr, Op: op, Value: v}}
}

// T11.5: the parser builds exactly the hand-built tree, and rejects bad
// input with an error (never a panic).
func TestParseCondition(t *testing.T) {
	good := []struct {
		in   string
		want Cond
	}{
		{"attribute_exists(pk)", Cond{Exists: "pk"}},
		{"attribute_not_exists(pk)", Cond{NotExists: "pk"}},
		{"ATTRIBUTE_NOT_EXISTS( pk )", Cond{NotExists: "pk"}},
		{"balance >= 80", cmpc("balance", ">=", N(80))},
		{"balance>=80", cmpc("balance", ">=", N(80))},
		{"balance = 0", cmpc("balance", "=", N(0))},
		{"balance < -5", cmpc("balance", "<", N(-5))},
		{"balance <= 9223372036854775807", cmpc("balance", "<=", N(9223372036854775807))},
		{"balance > -9223372036854775808", cmpc("balance", ">", N(-9223372036854775808))},
		{"status <> 'closed'", cmpc("status", "<>", S("closed"))},
		{`status != "closed"`, cmpc("status", "<>", S("closed"))},
		{`name = "a b c"`, cmpc("name", "=", S("a b c"))},
		{`name = ""`, cmpc("name", "=", S(""))},
		{`name = 'it\'s'`, cmpc("name", "=", S("it's"))},
		{"vip = true", cmpc("vip", "=", Bool(true))},
		{"vip = FALSE", cmpc("vip", "=", Bool(false))},
		{"acct#1.balance >= 1", cmpc("acct#1.balance", ">=", N(1))},
		{"_x-y = 1", cmpc("_x-y", "=", N(1))},
		{"a = 1 AND b = 2", Cond{And: []Cond{cmpc("a", "=", N(1)), cmpc("b", "=", N(2))}}},
		{"a = 1 and b = 2 and c = 3", Cond{And: []Cond{cmpc("a", "=", N(1)), cmpc("b", "=", N(2)), cmpc("c", "=", N(3))}}},
		{"a = 1 OR b = 2", Cond{Or: []Cond{cmpc("a", "=", N(1)), cmpc("b", "=", N(2))}}},
		{"a = 1 OR b = 2 AND c = 3", Cond{Or: []Cond{cmpc("a", "=", N(1)), {And: []Cond{cmpc("b", "=", N(2)), cmpc("c", "=", N(3))}}}}},
		{"(a = 1 OR b = 2) AND c = 3", Cond{And: []Cond{{Or: []Cond{cmpc("a", "=", N(1)), cmpc("b", "=", N(2))}}, cmpc("c", "=", N(3))}}},
		{"NOT a = 1", Cond{Not: &Cond{Cmp: &CmpCond{Attr: "a", Op: "=", Value: N(1)}}}},
		{"not not attribute_exists(a)", Cond{Not: &Cond{Not: &Cond{Exists: "a"}}}},
		{"NOT (a = 1 AND b = 2)", Cond{Not: &Cond{And: []Cond{cmpc("a", "=", N(1)), cmpc("b", "=", N(2))}}}},
		{"attribute_not_exists(pk) OR balance >= 80", Cond{Or: []Cond{{NotExists: "pk"}, cmpc("balance", ">=", N(80))}}},
		{"((a = 1))", cmpc("a", "=", N(1))},
		{"  a  =  1  ", cmpc("a", "=", N(1))},
		{"orders = 1", cmpc("orders", "=", N(1))},       // a name starting with a keyword
		{"android = 1", cmpc("android", "=", N(1))},     // likewise
		{"nothing = 'x'", cmpc("nothing", "=", S("x"))}, // likewise
	}
	for _, tc := range good {
		got, err := ParseCondition(tc.in)
		if err != nil {
			t.Fatalf("%q: %v", tc.in, err)
		}
		if !reflect.DeepEqual(*got, tc.want) {
			t.Fatalf("%q:\n got %+v\nwant %+v", tc.in, *got, tc.want)
		}
		// Every parsed tree converts to the server's tree without error.
		if _, err := got.ToKV(); err != nil {
			t.Fatalf("%q: tree rejected by the server conversion: %v", tc.in, err)
		}
	}
	bad := []string{
		"", "   ", "balance", "balance >=", ">= 80", "balance >= 80 AND", "AND a = 1", "a = 1 OR",
		"(a = 1", "a = 1)", "attribute_exists", "attribute_exists(", "attribute_exists()", "attribute_exists(a",
		"attribute_exists(1)", "a = 'unterminated", "a = 99999999999999999999", "a == 1", "a = b",
		"a = 1 b = 2", "a ! 1", "a => 1", "a = @", "NOT", "a = 1 AND AND b = 2", strings.Repeat("(", 100) + "a = 1" + strings.Repeat(")", 100),
	}
	for _, in := range bad {
		if c, err := ParseCondition(in); err == nil {
			t.Fatalf("%q: accepted as %+v", in, c)
		}
	}
	if n := len(good) + len(bad); n < 40 {
		t.Fatalf("only %d cases", n)
	}
}

// T11.5: the parser never panics, and anything it accepts is a tree the
// server conversion accepts.
func FuzzParseCondition(f *testing.F) {
	for _, s := range []string{"attribute_not_exists(pk) OR balance >= 80", "NOT (a = 'x' AND b <> true)", "a = -1", "((("} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseCondition(s)
		if err != nil {
			return
		}
		if _, err := c.ToKV(); err != nil {
			t.Fatalf("%q parsed into a tree the server rejects: %v", s, err)
		}
	})
}
