// Package kv is Quorum's replicated state machine: DynamoDB-style items,
// condition expressions, update actions, and client sessions for
// exactly-once writes (DESIGN 8.3).
//
// Two rules carry the correctness story:
//
//  1. Conditions are evaluated when a command is applied, on every replica,
//     against the state at that log position. Never when the request reaches
//     the leader: that would be the check-then-write race inside the
//     database (planted bug B10).
//  2. Apply is deterministic: no clock, no randomness, no dependence on map
//     iteration order. Every replica that applies the same log ends with the
//     same state.
//
// Sessions (Raft thesis 6.3): a client registers a session through the log;
// its id is the log index of the registration, so it is the same on every
// replica. Each write carries (session, seq). The state machine remembers,
// per session, the last seq applied and its result, so a retried command is
// answered from memory instead of being applied twice.
package kv
