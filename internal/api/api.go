// Package api holds the HTTP/JSON types shared by the server and the client
// library, and their conversion to the state machine's types.
//
// The shape follows DynamoDB's: typed attribute values ({"N": "80"},
// {"S": "x"}, {"BOOL": true}), numbers as decimal strings. Conditions travel
// as a JSON tree (DESIGN D9); the string parser lives at the edge, in the
// client and CLI, so the server and the replicated log never depend on it.
//
//	POST /v1/RegisterSession  {}                                -> {"Session": 12}
//	POST /v1/PutItem          {"Key", "Item", "Condition", "Session", "Seq"}
//	POST /v1/UpdateItem       {"Key", "Update", "Condition", "ReturnValues", "Session", "Seq"}
//	POST /v1/DeleteItem       {"Key", "Condition", "Session", "Seq"}
//	POST /v1/GetItem          {"Key"}                           -> {"Item", "Found"}
//	GET  /status, GET /metrics
//
// Errors: 400 ValidationError or StaleRequest, 409 ConditionalCheckFailed,
// 410 SessionExpired, 421 NotLeader (with the leader's address if known),
// 429 Throttled, 503 Unavailable (no leader, lost to a leader change, or
// timed out: the outcome is unknown and the client retries).
package api

import (
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/jsm05/quorum/internal/kv"
)

// AttrValue is one typed value. Exactly one field is set.
type AttrValue struct {
	S    *string `json:"S,omitempty"`
	N    *string `json:"N,omitempty"`
	BOOL *bool   `json:"BOOL,omitempty"`
}

// Item is an item's attributes.
type Item map[string]AttrValue

// Cond is a condition tree. Exactly one field is set.
type Cond struct {
	Exists    string `json:"Exists,omitempty"`    // attribute_exists(a)
	NotExists string `json:"NotExists,omitempty"` // attribute_not_exists(a)
	Cmp       *Cmp   `json:"Cmp,omitempty"`
	And       []Cond `json:"And,omitempty"`
	Or        []Cond `json:"Or,omitempty"`
	Not       *Cond  `json:"Not,omitempty"`
}

// Cmp compares an attribute with a literal.
type Cmp struct {
	Attr  string    `json:"Attr"`
	Op    string    `json:"Op"` // = <> < <= > >=
	Value AttrValue `json:"Value"`
}

// Update lists UpdateItem's actions.
type Update struct {
	Set    map[string]AttrValue `json:"Set,omitempty"`
	Add    map[string]AttrValue `json:"Add,omitempty"` // N values only
	Remove []string             `json:"Remove,omitempty"`
}

// WriteRequest is the body of PutItem, UpdateItem and DeleteItem.
type WriteRequest struct {
	Key          string  `json:"Key"`
	Item         Item    `json:"Item,omitempty"`
	Update       *Update `json:"Update,omitempty"`
	Condition    *Cond   `json:"Condition,omitempty"`
	ReturnValues string  `json:"ReturnValues,omitempty"` // UpdateItem: "ALL_NEW"
	Session      uint64  `json:"Session,omitempty"`
	Seq          uint64  `json:"Seq,omitempty"`
}

// GetRequest is the body of GetItem.
type GetRequest struct {
	Key string `json:"Key"`
}

// Response is every endpoint's reply.
type Response struct {
	Item       Item   `json:"Item,omitempty"`
	Found      bool   `json:"Found,omitempty"`
	Session    uint64 `json:"Session,omitempty"`
	Error      string `json:"Error,omitempty"`
	Message    string `json:"Message,omitempty"`
	LeaderAddr string `json:"LeaderAddr,omitempty"` // with NotLeader, if known
}

// Error codes in Response.Error.
const (
	ErrValidation    = "ValidationError"
	ErrStale         = "StaleRequest"
	ErrCondition     = "ConditionalCheckFailed"
	ErrSessionExpiry = "SessionExpired"
	ErrNotLeader     = "NotLeader"
	ErrThrottled     = "Throttled"
	ErrUnavailable   = "Unavailable"
)

// Status is the body of GET /status.
type Status struct {
	ID         int    `json:"ID"`
	Role       string `json:"Role"`
	Term       uint64 `json:"Term"`
	Leader     int    `json:"Leader"` // -1 if unknown
	LeaderAddr string `json:"LeaderAddr,omitempty"`
	Commit     uint64 `json:"Commit"`
	Applied    uint64 `json:"Applied"`
	LastIndex  uint64 `json:"LastIndex"`
	SnapIndex  uint64 `json:"SnapIndex"`
	StateHash  string `json:"StateHash,omitempty"` // only with /status?hash=1
}

var errBadValue = errors.New("api: an attribute value needs exactly one of S, N, BOOL")

// ToKV converts a value.
func (v AttrValue) ToKV() (kv.Value, error) {
	set := 0
	for _, ok := range []bool{v.S != nil, v.N != nil, v.BOOL != nil} {
		if ok {
			set++
		}
	}
	if set != 1 {
		return kv.Value{}, errBadValue
	}
	switch {
	case v.S != nil:
		return kv.S(*v.S), nil
	case v.N != nil:
		n, err := strconv.ParseInt(*v.N, 10, 64)
		if err != nil {
			return kv.Value{}, fmt.Errorf("api: N must be a 64-bit integer: %q", *v.N)
		}
		return kv.N(n), nil
	}
	return kv.Bool(*v.BOOL), nil
}

// FromKV converts a value.
func FromKV(v kv.Value) AttrValue {
	switch v.Kind {
	case kv.KindS:
		s := v.S
		return AttrValue{S: &s}
	case kv.KindN:
		s := strconv.FormatInt(v.N, 10)
		return AttrValue{N: &s}
	}
	b := v.B
	return AttrValue{BOOL: &b}
}

// S, N and Bool build values.
func S(s string) AttrValue { return AttrValue{S: &s} }
func N(n int64) AttrValue  { return FromKV(kv.N(n)) }
func Bool(b bool) AttrValue {
	return AttrValue{BOOL: &b}
}

// ToKV converts an item.
func (it Item) ToKV() (kv.Item, error) {
	if it == nil {
		return nil, nil
	}
	out := kv.Item{}
	for a, v := range it {
		x, err := v.ToKV()
		if err != nil {
			return nil, fmt.Errorf("attribute %q: %w", a, err)
		}
		out[a] = x
	}
	return out, nil
}

// ItemFromKV converts an item.
func ItemFromKV(it kv.Item) Item {
	if it == nil {
		return nil
	}
	out := Item{}
	for a, v := range it {
		out[a] = FromKV(v)
	}
	return out
}

var cmpOps = map[string]kv.CmpOp{"=": kv.CmpEq, "<>": kv.CmpNe, "<": kv.CmpLt, "<=": kv.CmpLe, ">": kv.CmpGt, ">=": kv.CmpGe}

// ToKV converts a condition tree.
func (c *Cond) ToKV() (*kv.Cond, error) {
	if c == nil {
		return nil, nil
	}
	set := 0
	for _, ok := range []bool{c.Exists != "", c.NotExists != "", c.Cmp != nil, c.And != nil, c.Or != nil, c.Not != nil} {
		if ok {
			set++
		}
	}
	if set != 1 {
		return nil, errors.New("api: a condition needs exactly one of Exists, NotExists, Cmp, And, Or, Not")
	}
	args := func(cs []Cond) ([]kv.Cond, error) {
		out := make([]kv.Cond, 0, len(cs))
		for i := range cs {
			k, err := cs[i].ToKV()
			if err != nil {
				return nil, err
			}
			out = append(out, *k)
		}
		return out, nil
	}
	switch {
	case c.Exists != "":
		return &kv.Cond{Op: kv.CondExists, Attr: c.Exists}, nil
	case c.NotExists != "":
		return &kv.Cond{Op: kv.CondNotExists, Attr: c.NotExists}, nil
	case c.Cmp != nil:
		op, ok := cmpOps[c.Cmp.Op]
		if !ok {
			return nil, fmt.Errorf("api: unknown comparison %q", c.Cmp.Op)
		}
		v, err := c.Cmp.Value.ToKV()
		if err != nil {
			return nil, err
		}
		return &kv.Cond{Op: kv.CondCmp, Attr: c.Cmp.Attr, Cmp: op, Value: &v}, nil
	case c.And != nil:
		a, err := args(c.And)
		return &kv.Cond{Op: kv.CondAnd, Args: a}, err
	case c.Or != nil:
		a, err := args(c.Or)
		return &kv.Cond{Op: kv.CondOr, Args: a}, err
	}
	n, err := c.Not.ToKV()
	if err != nil {
		return nil, err
	}
	return &kv.Cond{Op: kv.CondNot, Args: []kv.Cond{*n}}, nil
}

// CondFromKV converts a condition tree (the client's parser builds kv
// conditions).
func CondFromKV(c *kv.Cond) *Cond {
	if c == nil {
		return nil
	}
	conv := func(cs []kv.Cond) []Cond {
		out := make([]Cond, len(cs))
		for i := range cs {
			out[i] = *CondFromKV(&cs[i])
		}
		return out
	}
	switch c.Op {
	case kv.CondExists:
		return &Cond{Exists: c.Attr}
	case kv.CondNotExists:
		return &Cond{NotExists: c.Attr}
	case kv.CondCmp:
		op := ""
		for s, k := range cmpOps {
			if k == c.Cmp {
				op = s
			}
		}
		var v AttrValue
		if c.Value != nil {
			v = FromKV(*c.Value)
		}
		return &Cond{Cmp: &Cmp{Attr: c.Attr, Op: op, Value: v}}
	case kv.CondAnd:
		return &Cond{And: conv(c.Args)}
	case kv.CondOr:
		return &Cond{Or: conv(c.Args)}
	case kv.CondNot:
		if len(c.Args) == 1 {
			return &Cond{Not: CondFromKV(&c.Args[0])}
		}
	}
	return &Cond{} // invalid; the server will say so
}

// ToKV converts an update. Attributes are taken in sorted order, so the
// same request always encodes to the same log entry.
func (u *Update) ToKV() (*kv.Update, error) {
	if u == nil {
		return nil, nil
	}
	out := &kv.Update{Remove: u.Remove}
	for _, a := range sortedKeys(u.Set) {
		v, err := u.Set[a].ToKV()
		if err != nil {
			return nil, fmt.Errorf("api: update Set %q: %w", a, err)
		}
		out.Set = append(out.Set, kv.SetAction{Attr: a, Value: v})
	}
	for _, a := range sortedKeys(u.Add) {
		v, err := u.Add[a].ToKV()
		if err != nil || v.Kind != kv.KindN {
			return nil, fmt.Errorf("api: update Add %q: needs an N value", a)
		}
		out.Add = append(out.Add, kv.AddAction{Attr: a, Delta: v.N})
	}
	return out, nil
}

func sortedKeys(m map[string]AttrValue) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// Command builds the state machine command for a write request.
func (r *WriteRequest) Command(kind kv.CmdKind) (kv.Command, error) {
	c := kv.Command{Kind: kind, Key: r.Key, Session: r.Session, Seq: r.Seq, ReturnNew: r.ReturnValues == "ALL_NEW"}
	var err error
	if c.Item, err = r.Item.ToKV(); err != nil {
		return c, err
	}
	if c.Update, err = r.Update.ToKV(); err != nil {
		return c, err
	}
	if c.Cond, err = r.Condition.ToKV(); err != nil {
		return c, err
	}
	return c, nil
}
