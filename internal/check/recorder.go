package check

import "errors"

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
type Recorder struct{}

// NewRecorder returns an empty Recorder.
func NewRecorder() *Recorder { return &Recorder{} }

// Invoke records that client is about to send in.
func (r *Recorder) Invoke(client int, in Input) OpID {
	panic("not implemented")
}

// Complete records the answer to an earlier Invoke.
func (r *Recorder) Complete(id OpID, out Output) error {
	panic("not implemented")
}

// Abandon records that the client gave up on id without an answer.
func (r *Recorder) Abandon(id OpID) error {
	panic("not implemented")
}

// History returns the finished history.
func (r *Recorder) History() ([]Op, error) {
	panic("not implemented")
}
