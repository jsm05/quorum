package check

import (
	"fmt"
	"slices"

	"github.com/anishathalye/porcupine"
)

// Item is the model's state for one key: either absent, or present with an
// integer v. It is a plain value, so two states are equal exactly when ==
// says so. Porcupine relies on that.
type Item struct {
	Exists bool
	V      int64
}

func (s Item) String() string {
	if !s.Exists {
		return "absent"
	}
	return fmt.Sprintf("v=%d", s.V)
}

// Step is the sequential specification of the store, for a single key.
//
// Given the state before an operation, the operation's input and the output
// the client saw, it reports whether that output is possible from that state,
// and what the state becomes afterwards.
//
// It is deliberately written from scratch, in the simplest way possible, and
// shares no code with the server (see doc.go).
func Step(s Item, in Input, out Output) (bool, Item) {
	if in.Kind == OpGet {
		return getMatches(s, out), s
	}

	applies, next := apply(s, in)

	// Unknown outcome: the write may or may not have happened. Where the
	// checker places it, it happens if its condition holds there. Placing it
	// after everything else is the same as it never happening, so this one
	// rule covers both cases.
	if out.Unknown {
		if applies {
			return true, next
		}
		return true, s
	}

	// The client was told the write applied exactly when its condition held.
	if out.OK != applies {
		return false, s
	}
	if !applies {
		return true, s
	}
	// Debit and Credit also return the new value, which must match.
	if (in.Kind == OpDebit || in.Kind == OpCredit) && out.Value != next.V {
		return false, s
	}
	return true, next
}

// Apply runs one operation sequentially and returns the output a correct
// store must give and the new state. The log-witness check uses it to replay
// the committed log.
func Apply(s Item, in Input) (Output, Item) {
	if in.Kind == OpGet {
		return Output{Found: s.Exists, Value: s.V}, s
	}
	ok, next := apply(s, in)
	if !ok {
		return Output{OK: false}, s
	}
	out := Output{OK: true}
	if in.Kind == OpDebit || in.Kind == OpCredit {
		out.Value = next.V
	}
	return out, next
}

// getMatches reports whether a Get could have returned out in state s.
func getMatches(s Item, out Output) bool {
	if out.Unknown {
		return true // reads with unknown outcome observe nothing
	}
	if out.Found != s.Exists {
		return false
	}
	return !out.Found || out.Value == s.V
}

// apply returns whether the write's condition holds in s, and the state
// after the write if it does.
func apply(s Item, in Input) (bool, Item) {
	switch in.Kind {
	case OpPut:
		return true, Item{Exists: true, V: in.Value}
	case OpPutIfAbsent:
		return !s.Exists, Item{Exists: true, V: in.Value}
	case OpCas:
		return s.Exists && s.V == in.Old, Item{Exists: true, V: in.Value}
	case OpDebit:
		// A missing attribute fails a comparison, as in DynamoDB.
		return s.Exists && s.V >= in.Value, Item{Exists: true, V: s.V - in.Value}
	case OpCredit:
		// ADD on a missing attribute starts from 0, as in DynamoDB.
		base := int64(0)
		if s.Exists {
			base = s.V
		}
		return true, Item{Exists: true, V: base + in.Value}
	case OpDelete:
		return true, Item{}
	case OpDeleteIfExists:
		return s.Exists, Item{}
	default:
		panic(fmt.Sprintf("check: unknown op kind %d", in.Kind))
	}
}

// kvModel wraps Step for Porcupine. Porcupine works with interface values,
// so each function converts to and from this package's concrete types.
var kvModel = porcupine.Model{
	// Linearizability is a local property: a history is linearizable if and
	// only if the history of each key is. Checking keys separately turns one
	// big search into several small ones.
	Partition: partitionByKey,
	Init:      func() any { return Item{} },
	Step: func(state, input, output any) (bool, any) {
		return Step(state.(Item), input.(Input), output.(Output))
	},
	DescribeOperation: func(input, output any) string {
		return Describe(input.(Input), output.(Output))
	},
	DescribeState: func(state any) string {
		return state.(Item).String()
	},
}

// partitionByKey splits a history into one sub-history per key. Keys are
// sorted so the result is the same on every run.
func partitionByKey(history []porcupine.Operation) [][]porcupine.Operation {
	byKey := make(map[string][]porcupine.Operation)
	for _, op := range history {
		k := op.Input.(Input).Key
		byKey[k] = append(byKey[k], op)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	parts := make([][]porcupine.Operation, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, byKey[k])
	}
	return parts
}
