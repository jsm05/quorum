// Package node is the single-threaded driver that wires Raft to its WAL and
// to the outside world.
//
// Everything happens in one loop, one event at a time:
//
//  1. an event arrives (a tick, a message, a proposal),
//  2. it is fed to Raft,
//  3. while Raft has a Ready: write HardState and Entries to the WAL and
//     fsync, then send Messages, then apply CommittedEntries, then Advance.
//
// Step 3's order is the persistence rule. A node never sends a vote or an
// acknowledgement before the state behind it is durable.
//
// Learning that a write is durable is its own event (PersistDone). With
// Config.DiskLatency at 0 it happens at once. Above 0 the simulator can make
// fsync take time, so a slow disk is a testable case. While a Ready is being
// persisted, Raft keeps handling events but the next Ready waits: everything
// that queued up meanwhile goes out as one batch with one fsync (group
// commit).
//
// The driver reaches the world only through Env: no goroutines, no clock, no
// sockets. The simulator and (in M11) the real server each provide one.
package node
