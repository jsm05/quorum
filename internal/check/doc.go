// Package check decides whether a run of Quorum was correct.
//
// It records a history of client operations (when each one was invoked, when
// it returned, and what it returned) and asks a linearizability checker
// (Porcupine) whether some order of those operations, consistent with real
// time, explains every result against a simple sequential model of a
// key-value store.
//
// Rules this package keeps:
//   - The model is written from scratch here. It must never import the
//     server's own code (internal/kv), so a bug in the server cannot hide by
//     also being in the oracle.
//   - A write whose outcome is unknown (the client timed out) stays in the
//     history. Dropping it could turn a real violation into a pass.
package check
