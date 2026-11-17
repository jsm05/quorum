// Package raft is the Raft consensus algorithm as a pure state machine.
//
// It does no I/O, starts no goroutines and reads no clock. The caller (the
// node driver) feeds it events:
//
//	Tick()        one unit of logical time passed
//	Step(m)       a message arrived from a peer
//	Propose(data) a client wants a command appended (leader only)
//
// and then asks what to do with Ready(). A Ready lists, in this order:
//
//  1. HardState and Entries: write these to stable storage and fsync,
//  2. Messages: only then send these,
//  3. CommittedEntries: apply these to the state machine,
//
// and finally the caller calls Advance(rd). Step 1 before step 2 is the
// persistence rule: a vote or an acknowledgement must never reach another
// node before the state it promises is on disk (DESIGN 8.1).
//
// Because everything arrives through these few methods, the same code runs
// in the deterministic simulator and in the real server.
//
// References in comments are to the Raft paper (Ongaro and Ousterhout, 2014)
// and Ongaro's thesis.
package raft
