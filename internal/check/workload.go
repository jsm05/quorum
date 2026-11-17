package check

import (
	"fmt"
	"math/rand/v2"
)

// Workload picks the next operation for each client. It is the checker
// workload from TEST_SPEC section 4, shared by the M1 fake-store tests and
// the simulator's clients.
//
// The mix is chosen so that bugs leave visible traces:
//   - Put values are unique, so a stale read returns a value that is
//     provably old.
//   - Cas uses the last value this client saw, so about half succeed and
//     half fail, and two clients racing on one value is common.
//   - Debit and PutIfAbsent are not idempotent, so applying one twice, or
//     reporting a false failure, changes what later reads see.
//   - Half the traffic goes to one hot key, so operations overlap a lot.
//
// Workload is not safe for use from several goroutines.
type Workload struct {
	rng       *rand.Rand
	keys      []string
	nextValue int64
	lastSeen  map[seenKey]int64
}

type seenKey struct {
	client int
	key    string
}

// opWeights is the operation mix, out of 200.
var opWeights = []struct {
	kind   OpKind
	weight int
}{
	{OpGet, 60},
	{OpPut, 30},
	{OpPutIfAbsent, 20},
	{OpCas, 30},
	{OpDebit, 30},
	{OpCredit, 20},
	{OpDelete, 5},
	{OpDeleteIfExists, 5},
}

// NewWorkload returns a workload over keys k0..k(n-1). All randomness comes
// from rng, so the same seed always gives the same sequence of operations.
func NewWorkload(rng *rand.Rand, numKeys int) *Workload {
	if numKeys < 1 {
		panic("check: NewWorkload needs at least one key")
	}
	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%d", i)
	}
	return &Workload{
		rng:       rng,
		keys:      keys,
		nextValue: 100,
		lastSeen:  make(map[seenKey]int64),
	}
}

// Next returns the next operation for client.
func (w *Workload) Next(client int) Input {
	key := w.pickKey()
	switch kind := w.pickKind(); kind {
	case OpGet, OpDelete, OpDeleteIfExists:
		return Input{Kind: kind, Key: key}
	case OpPut, OpPutIfAbsent:
		return Input{Kind: kind, Key: key, Value: w.uniqueValue()}
	case OpCas:
		old, ok := w.lastSeen[seenKey{client, key}]
		if !ok {
			old = w.rng.Int64N(20)
		}
		return Input{Kind: OpCas, Key: key, Old: old, Value: w.uniqueValue()}
	case OpDebit, OpCredit:
		return Input{Kind: kind, Key: key, Value: 1 + w.rng.Int64N(5)}
	default:
		panic(fmt.Sprintf("check: workload picked unknown kind %d", kind))
	}
}

// Observe tells the workload what a client saw, so later Cas operations use
// a realistic expected value.
func (w *Workload) Observe(client int, in Input, out Output) {
	if out.Unknown {
		return
	}
	k := seenKey{client, in.Key}
	switch in.Kind {
	case OpGet:
		if out.Found {
			w.lastSeen[k] = out.Value
		} else {
			delete(w.lastSeen, k)
		}
	case OpPut, OpPutIfAbsent, OpCas:
		if out.OK {
			w.lastSeen[k] = in.Value
		}
	case OpDebit, OpCredit:
		if out.OK {
			w.lastSeen[k] = out.Value
		}
	case OpDelete, OpDeleteIfExists:
		if out.OK {
			delete(w.lastSeen, k)
		}
	}
}

func (w *Workload) pickKey() string {
	if len(w.keys) == 1 || w.rng.IntN(2) == 0 {
		return w.keys[0] // the hot key gets half the traffic
	}
	return w.keys[1+w.rng.IntN(len(w.keys)-1)]
}

func (w *Workload) pickKind() OpKind {
	n := w.rng.IntN(200)
	for _, ow := range opWeights {
		if n < ow.weight {
			return ow.kind
		}
		n -= ow.weight
	}
	panic("check: op weights do not add up to 200")
}

func (w *Workload) uniqueValue() int64 {
	w.nextValue++
	return w.nextValue
}
