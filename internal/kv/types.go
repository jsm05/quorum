package kv

import "errors"

// Kind is an attribute's type.
type Kind uint8

const (
	KindS    Kind = 1 // string
	KindN    Kind = 2 // 64-bit integer (money in minor units; no floats)
	KindBool Kind = 3
)

// Value is one attribute value.
type Value struct {
	Kind Kind   `json:"k"`
	S    string `json:"s,omitempty"`
	N    int64  `json:"n,omitempty"`
	B    bool   `json:"b,omitempty"`
}

func S(s string) Value  { return Value{Kind: KindS, S: s} }
func N(n int64) Value   { return Value{Kind: KindN, N: n} }
func Bool(b bool) Value { return Value{Kind: KindBool, B: b} }

// Item is a flat map of attributes.
type Item map[string]Value

// Clone returns a copy of the item.
func (it Item) Clone() Item {
	if it == nil {
		return nil
	}
	c := make(Item, len(it))
	for k, v := range it {
		c[k] = v
	}
	return c
}

// CondOp is a condition node type.
type CondOp string

const (
	CondAnd       CondOp = "and"
	CondOr        CondOp = "or"
	CondNot       CondOp = "not"
	CondExists    CondOp = "exists"     // attribute_exists(attr)
	CondNotExists CondOp = "not_exists" // attribute_not_exists(attr)
	CondCmp       CondOp = "cmp"        // attr <cmp> value
)

// CmpOp is a comparison operator.
type CmpOp string

const (
	CmpEq CmpOp = "="
	CmpNe CmpOp = "<>"
	CmpLt CmpOp = "<"
	CmpLe CmpOp = "<="
	CmpGt CmpOp = ">"
	CmpGe CmpOp = ">="
)

// Cond is a condition expression as a tree. On the wire and in the log it
// is JSON; parsing a DynamoDB-style string happens at the edge (M11), so the
// replicated log never depends on parser behaviour.
type Cond struct {
	Op    CondOp `json:"op"`
	Attr  string `json:"attr,omitempty"`
	Cmp   CmpOp  `json:"cmp,omitempty"`
	Value *Value `json:"value,omitempty"`
	Args  []Cond `json:"args,omitempty"`
}

// Update is UpdateItem's action list. Each attribute may appear at most once
// across all actions.
type Update struct {
	Set    []SetAction `json:"set,omitempty"`
	Add    []AddAction `json:"add,omitempty"`
	Remove []string    `json:"remove,omitempty"`
}

type SetAction struct {
	Attr  string `json:"attr"`
	Value Value  `json:"value"`
}

type AddAction struct {
	Attr  string `json:"attr"`
	Delta int64  `json:"delta"`
}

// CmdKind is the type of a replicated command.
type CmdKind uint8

const (
	CmdRegister CmdKind = 1 // open a session
	CmdGet      CmdKind = 2
	CmdPut      CmdKind = 3
	CmdUpdate   CmdKind = 4
	CmdDelete   CmdKind = 5
)

// Command is what goes into the Raft log.
type Command struct {
	Kind      CmdKind `json:"kind"`
	Session   uint64  `json:"session,omitempty"`
	Seq       uint64  `json:"seq,omitempty"`
	Key       string  `json:"key,omitempty"`
	Item      Item    `json:"item,omitempty"`
	Update    *Update `json:"update,omitempty"`
	Cond      *Cond   `json:"cond,omitempty"`
	ReturnNew bool    `json:"return_new,omitempty"` // UpdateItem: return the item as written
}

// Status is the outcome of applying a command.
type Status uint8

const (
	StatusOK              Status = 1
	StatusConditionFailed Status = 2
	StatusSessionExpired  Status = 3 // unknown or evicted session: not applied
	StatusStale           Status = 4 // seq lower than the session's last: not applied
	StatusInvalid         Status = 5 // bad command or a type/overflow/size error: not applied
)

// Result is what applying a command returns to the client.
type Result struct {
	Status  Status `json:"status"`
	Found   bool   `json:"found,omitempty"`   // Get
	Item    Item   `json:"item,omitempty"`    // Get, or Update with ReturnNew
	Session uint64 `json:"session,omitempty"` // Register
	Err     string `json:"err,omitempty"`     // Invalid
	// Fresh is true if the command changed (or could have changed) state
	// now, false if the answer came from the session table. Not sent to
	// clients; the simulator uses it to check exactly-once (INV-9).
	Fresh bool `json:"-"`
}

// Limits.
const (
	MaxKeyLen          = 1024
	MaxItemSize        = 64 << 10
	MaxCondDepth       = 32
	DefaultMaxSessions = 10000
)

// Errors explaining why a command is invalid.
var (
	ErrInvalid  = errors.New("kv: invalid command")
	ErrType     = errors.New("kv: ADD on a non-number attribute")
	ErrOverflow = errors.New("kv: integer overflow")
	ErrTooLarge = errors.New("kv: item too large")
)
