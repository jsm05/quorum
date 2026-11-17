package check

import (
	"errors"
	"fmt"
	"sync"
)

// OpID identifies one in-flight operation in a Recorder.
type OpID int

// Errors returned by the Recorder when it is used wrongly. These point at a
// bug in the test harness, not in the system under test.
var (
	ErrUnknownOp      = errors.New("check: unknown operation id")
	ErrAlreadyEnded   = errors.New("check: operation already completed or abandoned")
	ErrHistoryClosed  = errors.New("check: history already taken")
	ErrUnknownInvalid = errors.New("check: use Abandon for an unknown outcome, not Complete")
)

// Recorder builds a history while a test runs.
//
// The harness calls Invoke just before sending a request and Complete when
// the answer arrives. If the client gives up, it calls Abandon: the outcome
// is unknown. Timestamps come from an internal counter that goes up by one on
// every call, so they are strictly increasing and their order is the order
// the calls happened in.
//
// The simulator is single-threaded, so the counter order is exactly
// real-time order. The real-process harness (M12) calls the Recorder from
// many goroutines, so every method takes a lock: whichever call takes the
// lock first gets the smaller timestamp.
type Recorder struct {
	mu      sync.Mutex
	clock   int64
	entries []entry
	closed  bool
}

type entry struct {
	op        Op
	ended     bool // Complete or Abandon was called
	abandoned bool // the outcome is unknown
}

// NewRecorder returns an empty Recorder.
func NewRecorder() *Recorder { return &Recorder{} }

// tick returns the next timestamp. The caller must hold r.mu.
func (r *Recorder) tick() int64 {
	r.clock++
	return r.clock
}

// Invoke records that client is about to send in.
func (r *Recorder) Invoke(client int, in Input) OpID {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		panic("check: Invoke after History")
	}
	id := OpID(len(r.entries))
	r.entries = append(r.entries, entry{op: Op{Client: client, Input: in, Call: r.tick()}})
	return id
}

// Complete records the answer to an earlier Invoke.
func (r *Recorder) Complete(id OpID, out Output) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, err := r.open(id)
	if err != nil {
		return err
	}
	if out.Unknown {
		return ErrUnknownInvalid
	}
	e.op.Output = out
	e.op.Return = r.tick()
	e.ended = true
	return nil
}

// Abandon records that the client gave up on id without an answer.
func (r *Recorder) Abandon(id OpID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, err := r.open(id)
	if err != nil {
		return err
	}
	e.ended = true
	e.abandoned = true
	return nil
}

// open returns the entry for id if it can still be ended. The caller must
// hold r.mu.
func (r *Recorder) open(id OpID) (*entry, error) {
	if r.closed {
		return nil, ErrHistoryClosed
	}
	if id < 0 || int(id) >= len(r.entries) {
		return nil, fmt.Errorf("%w: %d", ErrUnknownOp, id)
	}
	e := &r.entries[id]
	if e.ended {
		return nil, fmt.Errorf("%w: %d (%s)", ErrAlreadyEnded, id, e.op.Input)
	}
	return e, nil
}

// History returns the finished history, sorted by call time. It can be
// called once.
//
// Operations that were abandoned, or never ended at all, have an unknown
// outcome:
//   - writes stay in, with Output.Unknown set and a return time later than
//     every other timestamp, because they may have taken effect;
//   - reads are dropped, because they change nothing.
func (r *Recorder) History() ([]Op, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrHistoryClosed
	}
	r.closed = true

	end := r.clock + 1
	hist := make([]Op, 0, len(r.entries))
	for _, e := range r.entries {
		op := e.op
		if !e.ended || e.abandoned {
			if !op.Input.Kind.IsWrite() {
				continue
			}
			op.Output = Output{Unknown: true}
			op.Return = end
		}
		hist = append(hist, op)
	}
	// Entries were appended in Invoke order, so hist is already sorted by Call.
	return hist, nil
}
