package check

import "fmt"

// OpKind is the type of a client operation in a history.
//
// Each kind maps to one DynamoDB-style request. The full list and the share
// of each in the workload are in TEST_SPEC section 4.
type OpKind int

const (
	OpGet            OpKind = iota // GetItem
	OpPut                          // PutItem, unconditional
	OpPutIfAbsent                  // PutItem with attribute_not_exists
	OpCas                          // UpdateItem SET v = New IF v = Old
	OpDebit                        // UpdateItem ADD v -Amount IF v >= Amount
	OpCredit                       // UpdateItem ADD v Amount
	OpDelete                       // DeleteItem, unconditional
	OpDeleteIfExists               // DeleteItem with attribute_exists
)

var opKindNames = [...]string{
	OpGet:            "get",
	OpPut:            "put",
	OpPutIfAbsent:    "putIfAbsent",
	OpCas:            "cas",
	OpDebit:          "debit",
	OpCredit:         "credit",
	OpDelete:         "delete",
	OpDeleteIfExists: "deleteIfExists",
}

func (k OpKind) String() string {
	if k < 0 || int(k) >= len(opKindNames) {
		return fmt.Sprintf("OpKind(%d)", int(k))
	}
	return opKindNames[k]
}

// IsWrite reports whether the operation can change state. Only writes stay
// in the history when their outcome is unknown.
func (k OpKind) IsWrite() bool { return k != OpGet }

// Input is what the client asked for.
//
// Every item has a single integer attribute v. Which fields matter depends
// on Kind:
//
//	Put, PutIfAbsent   Value is the new v
//	Cas                Old is the expected v, Value is the new v
//	Debit, Credit      Value is the amount
type Input struct {
	Kind  OpKind
	Key   string
	Value int64
	Old   int64
}

func (in Input) String() string {
	switch in.Kind {
	case OpGet, OpDelete, OpDeleteIfExists:
		return fmt.Sprintf("%s(%s)", in.Kind, in.Key)
	case OpCas:
		return fmt.Sprintf("cas(%s, %d->%d)", in.Key, in.Old, in.Value)
	default:
		return fmt.Sprintf("%s(%s, %d)", in.Kind, in.Key, in.Value)
	}
}

// Output is what the client saw come back.
//
//	Unknown   the client gave up (timeout). Nothing else is meaningful.
//	OK        writes: true if the write was applied, false if its
//	          condition failed. Unconditional writes always report true.
//	Found     Get only: whether the item exists.
//	Value     Get: v when found. Debit and Credit: the new v when OK.
type Output struct {
	Unknown bool
	OK      bool
	Found   bool
	Value   int64
}

// Op is one completed (or abandoned) operation in a history.
//
// Call and Return are timestamps from one clock that only moves forward.
// Two operations are concurrent if their [Call, Return] intervals overlap.
type Op struct {
	Client int // zero-indexed, used to draw one row per client in the visualisation
	Input  Input
	Output Output
	Call   int64
	Return int64
}

// Describe returns a short human-readable form, e.g. "debit(k0, 3) -> ok 7".
func Describe(in Input, out Output) string {
	if out.Unknown {
		return in.String() + " -> ?"
	}
	switch in.Kind {
	case OpGet:
		if !out.Found {
			return in.String() + " -> not found"
		}
		return fmt.Sprintf("%s -> %d", in, out.Value)
	case OpDebit, OpCredit:
		if out.OK {
			return fmt.Sprintf("%s -> ok %d", in, out.Value)
		}
		return in.String() + " -> failed"
	default:
		if out.OK {
			return in.String() + " -> ok"
		}
		return in.String() + " -> failed"
	}
}
