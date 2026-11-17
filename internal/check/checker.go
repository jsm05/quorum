package check

import "time"

// Verdict is the checker's answer for a whole history.
type Verdict string

const (
	// Ok: some order of the operations, consistent with real time, explains
	// every output.
	Ok Verdict = "Ok"
	// Illegal: no such order exists. The history is not linearizable.
	Illegal Verdict = "Illegal"
	// Unknown: the checker ran out of time. Never counted as a pass.
	Unknown Verdict = "Unknown"
)

// Result is the outcome of Check.
type Result struct {
	Verdict Verdict
}

// Check decides whether history is linearizable, giving up after timeout.
func Check(history []Op, timeout time.Duration) Result {
	panic("not implemented")
}

// Visualize writes an HTML page showing the history and, for an Illegal
// verdict, the longest partial order the checker could build.
func (r Result) Visualize(path string) error {
	panic("not implemented")
}
