package check

import "math/rand/v2"

// Fake stores for proving the checker works (M1).
//
// Each fake sees an operation in two steps: begin (the request arrives) and
// finish (the reply leaves). Between the two, other operations may begin and
// finish, and tick may run background work. A correct store makes each
// operation take effect at a single instant between begin and finish. The
// broken stores each break that in one specific way.
//
// fakeApply is a second, independent implementation of the store semantics,
// written separately from the model in model.go on purpose.

type fakeStore interface {
	begin(id int, in Input)
	finish(id int) Output
	tick()
}

// fakeApply runs one operation against state and returns the new state and
// the output a correct store would send.
func fakeApply(state map[string]Item, in Input) Output {
	cur := state[in.Key]
	switch in.Kind {
	case OpGet:
		return Output{Found: cur.Exists, Value: cur.V}
	case OpPut:
		state[in.Key] = Item{Exists: true, V: in.Value}
		return Output{OK: true}
	case OpPutIfAbsent:
		if cur.Exists {
			return Output{OK: false}
		}
		state[in.Key] = Item{Exists: true, V: in.Value}
		return Output{OK: true}
	case OpCas:
		if !cur.Exists || cur.V != in.Old {
			return Output{OK: false}
		}
		state[in.Key] = Item{Exists: true, V: in.Value}
		return Output{OK: true}
	case OpDebit:
		if !cur.Exists || cur.V < in.Value {
			return Output{OK: false}
		}
		state[in.Key] = Item{Exists: true, V: cur.V - in.Value}
		return Output{OK: true, Value: cur.V - in.Value}
	case OpCredit:
		state[in.Key] = Item{Exists: true, V: cur.V + in.Value}
		return Output{OK: true, Value: cur.V + in.Value}
	case OpDelete:
		delete(state, in.Key)
		return Output{OK: true}
	case OpDeleteIfExists:
		if !cur.Exists {
			return Output{OK: false}
		}
		delete(state, in.Key)
		return Output{OK: true}
	}
	panic("fakeApply: unknown kind")
}

// copyState returns a copy of a fake's state map.
func copyState(m map[string]Item) map[string]Item {
	c := make(map[string]Item, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// atomicStore is correct. Each operation takes effect when it finishes.
// About 3% of operations time out: they take effect or not at random and the
// client is told nothing, which exercises unknown outcomes.
type atomicStore struct {
	rng     *rand.Rand
	state   map[string]Item
	pending map[int]Input
}

func newAtomicStore(rng *rand.Rand) fakeStore {
	return &atomicStore{rng: rng, state: map[string]Item{}, pending: map[int]Input{}}
}

func (s *atomicStore) begin(id int, in Input) { s.pending[id] = in }
func (s *atomicStore) tick()                  {}
func (s *atomicStore) finish(id int) Output {
	in := s.pending[id]
	delete(s.pending, id)
	if s.rng.IntN(100) < 3 {
		if s.rng.IntN(2) == 0 {
			fakeApply(s.state, in)
		}
		return Output{Unknown: true}
	}
	return fakeApply(s.state, in)
}

// staleReadStore writes to a primary and serves reads from a replica that
// copies the primary only now and then. Broken: a read can miss a write that
// already finished.
type staleReadStore struct {
	rng              *rand.Rand
	primary, replica map[string]Item
	pending          map[int]Input
}

func newStaleReadStore(rng *rand.Rand) fakeStore {
	return &staleReadStore{rng: rng, primary: map[string]Item{}, replica: map[string]Item{}, pending: map[int]Input{}}
}

func (s *staleReadStore) begin(id int, in Input) { s.pending[id] = in }
func (s *staleReadStore) tick() {
	if s.rng.IntN(5) == 0 {
		s.replica = copyState(s.primary)
	}
}
func (s *staleReadStore) finish(id int) Output {
	in := s.pending[id]
	delete(s.pending, id)
	if in.Kind == OpGet {
		return fakeApply(s.replica, in)
	}
	return fakeApply(s.primary, in)
}

// lostWriteStore acknowledges about 5% of writes without applying them.
// Broken: an acknowledged write disappears.
type lostWriteStore struct {
	rng     *rand.Rand
	state   map[string]Item
	pending map[int]Input
}

func newLostWriteStore(rng *rand.Rand) fakeStore {
	return &lostWriteStore{rng: rng, state: map[string]Item{}, pending: map[int]Input{}}
}

func (s *lostWriteStore) begin(id int, in Input) { s.pending[id] = in }
func (s *lostWriteStore) tick()                  {}
func (s *lostWriteStore) finish(id int) Output {
	in := s.pending[id]
	delete(s.pending, id)
	if in.Kind.IsWrite() && s.rng.IntN(100) < 5 {
		return fakeApply(copyState(s.state), in) // reply as if applied, keep nothing
	}
	return fakeApply(s.state, in)
}

// doubleApplyStore applies about 5% of writes twice, like a retry with no
// deduplication. Broken: one debit takes money twice.
type doubleApplyStore struct {
	rng     *rand.Rand
	state   map[string]Item
	pending map[int]Input
}

func newDoubleApplyStore(rng *rand.Rand) fakeStore {
	return &doubleApplyStore{rng: rng, state: map[string]Item{}, pending: map[int]Input{}}
}

func (s *doubleApplyStore) begin(id int, in Input) { s.pending[id] = in }
func (s *doubleApplyStore) tick()                  {}
func (s *doubleApplyStore) finish(id int) Output {
	in := s.pending[id]
	delete(s.pending, id)
	out := fakeApply(s.state, in)
	if in.Kind.IsWrite() && s.rng.IntN(100) < 5 {
		fakeApply(s.state, in) // the duplicate; its reply is never seen
	}
	return out
}

// lateEffectStore replies as soon as it has computed a write's result, but
// the write only lands a few ticks later. Broken: a client can finish a write
// and then fail to read it.
type lateEffectStore struct {
	rng     *rand.Rand
	state   map[string]Item
	pending map[int]Input
	queue   []lateWrite
}

type lateWrite struct {
	in    Input
	ticks int
}

func newLateEffectStore(rng *rand.Rand) fakeStore {
	return &lateEffectStore{rng: rng, state: map[string]Item{}, pending: map[int]Input{}}
}

func (s *lateEffectStore) begin(id int, in Input) { s.pending[id] = in }
func (s *lateEffectStore) tick() {
	kept := s.queue[:0]
	for _, w := range s.queue {
		w.ticks--
		if w.ticks <= 0 {
			fakeApply(s.state, w.in)
		} else {
			kept = append(kept, w)
		}
	}
	s.queue = kept
}
func (s *lateEffectStore) finish(id int) Output {
	in := s.pending[id]
	delete(s.pending, id)
	if !in.Kind.IsWrite() {
		return fakeApply(s.state, in)
	}
	out := fakeApply(copyState(s.state), in) // the answer the client gets now
	s.queue = append(s.queue, lateWrite{in: in, ticks: 1 + s.rng.IntN(3)})
	return out
}

// staleConditionStore reads the item when the request arrives, evaluates
// the condition and computes the result against that copy, then writes the
// result when it finishes. Broken: two concurrent debits both pass the
// balance check (the check-then-write race from DESIGN section 2).
type staleConditionStore struct {
	rng      *rand.Rand
	state    map[string]Item
	pending  map[int]Input
	snapshot map[int]Item
}

func newStaleConditionStore(rng *rand.Rand) fakeStore {
	return &staleConditionStore{rng: rng, state: map[string]Item{}, pending: map[int]Input{}, snapshot: map[int]Item{}}
}

func (s *staleConditionStore) begin(id int, in Input) {
	s.pending[id] = in
	s.snapshot[id] = s.state[in.Key]
}
func (s *staleConditionStore) tick() {}
func (s *staleConditionStore) finish(id int) Output {
	in, snap := s.pending[id], s.snapshot[id]
	delete(s.pending, id)
	delete(s.snapshot, id)

	// Evaluate against the copy taken at begin, then write the result.
	view := map[string]Item{}
	if snap.Exists {
		view[in.Key] = snap
	}
	if in.Kind == OpGet {
		return fakeApply(s.state, in) // reads are fine
	}
	out := fakeApply(view, in)
	if out.OK {
		if item, ok := view[in.Key]; ok {
			s.state[in.Key] = item
		} else {
			delete(s.state, in.Key)
		}
	}
	return out
}
