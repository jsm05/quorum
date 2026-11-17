package check

import (
	"errors"
	"fmt"
	"time"

	"github.com/anishathalye/porcupine"
)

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
	Elapsed time.Duration

	info    porcupine.LinearizationInfo
	hasInfo bool
}

// Check decides whether history is linearizable, giving up after timeout.
//
// Deciding linearizability is NP-hard in general. It stays fast here because
// the history is split by key (see kvModel.Partition), and each key only has
// a handful of operations running at the same moment.
func Check(history []Op, timeout time.Duration) Result {
	ops := make([]porcupine.Operation, len(history))
	for i, op := range history {
		ops[i] = porcupine.Operation{
			ClientId: op.Client,
			Input:    op.Input,
			Call:     op.Call,
			Output:   op.Output,
			Return:   op.Return,
		}
	}

	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(kvModel, ops, timeout)
	return Result{
		Verdict: toVerdict(res),
		Elapsed: time.Since(start),
		info:    info,
		hasInfo: true,
	}
}

func toVerdict(r porcupine.CheckResult) Verdict {
	switch r {
	case porcupine.Ok:
		return Ok
	case porcupine.Illegal:
		return Illegal
	default:
		return Unknown
	}
}

// Visualize writes an HTML page showing the history and, for an Illegal
// verdict, the longest partial order the checker could build. Open it in a
// browser to see which operation could not be explained.
func (r Result) Visualize(path string) error {
	if !r.hasInfo {
		return errors.New("check: Visualize on a Result that did not come from Check")
	}
	if err := porcupine.VisualizePath(kvModel, r.info, path); err != nil {
		return fmt.Errorf("write visualisation %s: %w", path, err)
	}
	return nil
}
