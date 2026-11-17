// Package sim is a deterministic simulator for running Quorum nodes under
// faults.
//
// The whole world runs on one goroutine: a virtual clock, a queue of events
// ordered by time, a network that can delay, drop, duplicate and partition
// messages, a CrashFS disk per node, and a nemesis that injects faults.
// Every random choice comes from a stream seeded by the run's seed, so a run
// is a pure function of its seed. A failure found on seed 48213 replays
// exactly, as often as needed.
//
// What it cannot find: bugs in code that does not run inside it (sockets,
// goroutines, timers in the real server), and bugs that only appear with
// real thread scheduling. The real-process harness (M12) covers those.
//
// Watch out for hidden inputs. Inside the simulator nothing may read the
// wall clock, start a goroutine, use the global random source, or depend on
// map iteration order. Any of those breaks replay, and TestDeterminism
// catches it.
package sim
