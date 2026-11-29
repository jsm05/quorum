# Quorum milestones

The build plan, in order. A milestone was done when every "Done when" item passed and the result was pushed. All sixteen are done; where an item changed on the way, [docs/DECISIONS.md](docs/DECISIONS.md) says what and why, and each milestone's numbers are in `results/`. Tests for each milestone are specified in [TEST_SPEC.md](TEST_SPEC.md). How the numbers are measured is in [EVAL_AND_METRICS.md](EVAL_AND_METRICS.md).

## Overview

| # | Milestone | Tier | Rough size | Headline after it |
|---|---|---|---|---|
| M1 | Oracle first: model, history, checker, broken fakes | A | 700 lines | Checker catches 5 of 5 broken fakes |
| M2 | Deterministic simulator, CrashFS, nemesis | A | 1,100 | Same seed gives the same run, byte for byte |
| M3 | WAL and Raft elections | A | 1,000 | At most one leader per term over 1,000 seeds |
| M4 | Raft log replication | A | 1,000 | Raft paper invariants hold over 2,000 seeds |
| M5 | KV state machine, conditional writes, sessions | A | 1,200 | First linearizability result: 1,000 seeds |
| M6 | Snapshots, log compaction, ReadIndex, CheckQuorum | A | 1,000 | **Tier A headline: 10,000 seeds, in-memory state** |
| M7 | LSM 1: memtable, WAL, recovery | B | 800 | Engine matches a map across random crashes |
| M8 | LSM 2: SSTables, bloom filters, flush, manifest | B | 1,100 | Measured bloom false positive rate |
| M9 | LSM 3: compaction, merging iterator, snapshots | B | 1,100 | Write and space amplification numbers |
| M10 | LSM as the Raft state machine | B | 700 | **Full-stack headline: 10,000 seeds on the real engine** |
| M11 | Real cluster: runtime, transport, HTTP API, client, CLI | C | 1,400 | Working 3-node cluster and CLI demo |
| M12 | Process-level chaos harness | C | 900 | 100 real-process fault runs |
| M13 | Benchmarks and three optimisations | C | 900 | Throughput, p99, failover time |
| M14 | Results, write-up, demo | C | docs | README with every number backed by a file |
| M15 | Snapshot streaming | C | 1,200 | A lagging follower catches up at 1 GB |
| M16 | Batching on the loop and overload | C | 300 | 4-vCPU peak 1,809 to 4,445 writes/s |

Sizes include tests and are estimates.

**Cut lines.** The order is deliberate: the correctness spine comes first, so the project has a defensible headline as early as M6.

- **Stop after M6**: Raft plus checker plus simulator with an in-memory state machine. Already a complete story.
- **Short on time**: do M1 to M6, then M11, a reduced M12 and M13, then M14. The LSM (M7 to M10) becomes "next".
- **M7 to M9 only need M2 and M3** (vfs, CrashFS, wal). They can be built any time after M3 if a change of pace helps.

## Code rules

1. No goroutines, locks, wall clock or unseeded randomness inside `raft`, `node`, `kv`, `lsm`, `wal`.
2. Every package has a `doc.go` with a short overview: what it does, what it promises, what it relies on.
3. Comments say why, and point at the source: `// Raft paper 5.4.2: only commit entries from the current term by counting`.
4. Functions stay under about 60 lines. No clever generics. Plain structs and interfaces.
5. Errors are wrapped with context (`fmt.Errorf("replay segment %d: %w", n, err)`). A broken invariant panics with a message that names the invariant.
6. Never iterate a map where order can change behaviour. Sort the keys first.

---

## M1. Oracle first

**Goal.** Build the thing that decides right from wrong before there is anything to judge. Prove it can fail a wrong system.

**Build**
- Repo scaffold: `go.mod` (`go 1.24`), vendored Porcupine `v1.3.1`, `Makefile`, `.gitignore`, GitHub Actions workflow (gofmt, vet, staticcheck, `go test -race`).
- `internal/check`: operation types, history recorder (invoke, complete, unknown outcome), the KV model for Porcupine with per-key partitioning, `Check(history)` returning `Ok`, `Illegal` or `Unknown` with a timeout, HTML visualisation written on failure.
- A seeded history generator that drives fake stores with concurrent clients.
- Fake stores: one correct, five broken (stale read, lost write, double apply, effect after response, condition checked on stale state).
- `docs/DECISIONS.md` and `docs/FAILURE_LOG.md` created.

**Out of scope.** Any networking, any Raft, any real storage.

**Done when**
- `make test` passes with `-race`, and CI is green on GitHub.
- Correct fake: 1,000 of 1,000 generated histories are `Ok`, 0 `Unknown`.
- Each of the 5 broken fakes is flagged `Illegal` within 100 histories. The table of histories-to-detect is printed and committed.
- All hand-written golden histories (TEST_SPEC T1.1) give the expected verdict, including the unknown-outcome cases.
- A failing history writes `out/violation-<seed>.html` that opens in a browser.
- A 2,000-operation, 8-client, 5-key history checks in under 2 seconds.

---

## M2. Deterministic simulator

**Goal.** A single-threaded world with virtual time, a hostile network and a forgetful disk, where every run is a pure function of its seed.

**Build**
- `internal/vfs`: `FS` and `File` interfaces, the OS implementation, and `CrashFS` (tracks synced and unsynced bytes and directory entries, drops the unsynced part on crash, can tear the last write, exposes a crash-point hook that counts filesystem operations).
- `internal/sim`: virtual clock, event queue, seeded random streams (separate streams for network, nemesis and clients), simulated network (per-link delay, drop, duplicate, reorder, partition matrix), the `Process` interface, nemesis schedule generator for the fault catalog (TEST_SPEC 3), trace log, trace hash.
- Sim client skeleton and workload generator that record into the M1 history.
- Two toy processes to test the pipeline end to end: a single-node store (correct), and a naive primary-backup store that acknowledges before replicating (wrong under partition).
- `cmd/quorum-sim`: `--seed`, `--seeds A-B`, `--profile`, `--replay`, results as JSON lines.

**Out of scope.** Raft.

**Done when**
- 100 seeds run twice each give identical trace hashes. Different seeds give different hashes.
- CrashFS tests pass: unsynced data is lost, synced data survives, a rename without a directory fsync is lost, a torn tail is produced when asked.
- The naive primary-backup store is flagged within 50 seeds, and `--replay <seed>` reproduces the identical violation.
- The single-node store passes 200 seeds with network faults.
- Simulator throughput is at least 200,000 events per second on the 2-vCPU build VM.

---

## M3. WAL and Raft elections

**Goal.** A durable log that survives torn writes, and a Raft core that elects at most one leader per term.

**Build**
- `internal/wal`: record format, segments, append, sync, replay with the torn-tail rule, deleting a prefix. Fuzz test for the decoder. Crash tests on CrashFS against a slice model.
- `internal/raft`: types, roles, `Tick`, PreVote and RequestVote, randomized timeouts, heartbeats, term rules, the log up-to-date check, `Ready` and `Advance`.
- `internal/node`: driver v0 that honours "persist, then send". Persistence completion arrives as an event (`PersistDone`), so the simulator can give fsync a duration.
- Simulator runs Raft nodes. Invariants INV-1 and INV-6. Liveness check after heal.
- `internal/bugs` with build tag `quorum_bugs`. Planted bugs B05 (vote not persisted) and B15 (WAL replays past a bad checksum).
- `make lint-core`: a CI check that fails if a core package starts a goroutine, reads the wall clock, uses the global random source, or imports `os` or `net` directly.

**Out of scope.** Replicating client entries.

**Done when**
- 1,000 seeds of the election profile: 0 violations of INV-1 and INV-6.
- In every seed, a leader exists within 5 virtual seconds of the final heal.
- A node isolated for 30 virtual seconds rejoins without changing the leader or the term (PreVote test).
- B05 and B15 are caught. Seeds-to-detect recorded.
- WAL fuzzing for 60 seconds finds no crash. WAL crash test: 5,000 random sequences with crashes match the model.

---

## M4. Raft log replication

**Goal.** Entries proposed on the leader become committed, in the same order, on every node, through crashes and partitions.

**Build**
- AppendEntries with the consistency check, conflict-term hints for fast backtracking, suffix truncation, per-follower progress, batch limits.
- Commit rule (current term only), no-op entry on election, ordered apply stream.
- Log backed by the WAL, full restart recovery.
- Invariants INV-2 to INV-8 and INV-10. The simulator tracks the canonical committed log.
- A trivial "append to a list" state machine for checking INV-5.
- Planted bugs B04 (commit old-term entries by counting), B06 (ack before fsync), B07 (skip the up-to-date check), B08 (no suffix truncation). A scripted test that replays the Raft paper's Figure 8 schedule.

**Out of scope.** Client semantics, snapshots.

**Done when**
- 2,000 seeds of crash and partition profiles: 0 invariant violations.
- After quiesce, all nodes hold identical committed logs in every seed.
- B04, B06, B07, B08 are caught by random seeds or, for B04, at minimum by the scripted Figure 8 test. Which one caught it is recorded honestly.
- A follower 10,000 entries behind with 5 conflicting terms catches up in fewer than 30 round trips.
- No committed entry is ever truncated (asserted in code, never fires).

---

## M5. KV state machine, conditional writes, sessions

**Goal.** The first real linearizability result: clients doing conditional writes with retries against a faulty cluster, checked end to end.

**Build**
- `internal/kv`: item model, attribute values, condition tree and evaluator, update actions, versioned command encoding, session table (register, dedup, deterministic LRU cap), `MemSM` implementing the `StateMachine` interface.
- Node driver: proposal waiters keyed by `(index, term)`, `NotLeader` with a hint, reads through the log for now.
- Sim client implementing the protocol in DESIGN 8.6. The checker workload (TEST_SPEC 4).
- Porcupine end to end. The log-witness cross-check. INV-9.
- Planted bugs B01 (leader reads locally), B02 (follower reads), B03 (ack before commit), B09 (dedup off), B10 (condition evaluated at propose time).
- `make sim`, `make bugs`. Violation artifacts.

**Out of scope.** Snapshots, ReadIndex, real networking.

**Done when**
- 1,000 seeds of the mixed profile: 0 violations, 0 unknown verdicts, 0 stuck runs.
- Median run completes at least 500 operations with a definite outcome (the zero is not vacuous).
- B01, B02, B03, B09, B10 are caught. Seeds-to-detect table committed to `results/`.
- Condition evaluator passes at least 60 table cases. Command decoder fuzzed for 60 seconds.
- Log-witness check and Porcupine agree on every seed.
- README results table gets its first row, labelled "in-memory state machine, no snapshots".

---

## M6. Snapshots, log compaction, ReadIndex, CheckQuorum

**Goal.** The log stops growing, lagging followers catch up from a snapshot, and reads stop costing a disk write. Then the Tier A headline run.

**Build**
- `MemSM` gets `Checkpoint`, `Snapshot`, `Restore` (snapshot file written with temp file, fsync, rename, directory fsync).
- WAL prefix truncation with a `SnapshotMarker`. InstallSnapshot in chunks. Restart from a snapshot.
- INV-11 and INV-12. Crash-point tests during snapshot write and install.
- ReadIndex and CheckQuorum. Reads move off the log.
- Planted bugs B11 (sessions left out of the snapshot) and B12 (ReadIndex served before the leader commits in its term).
- The snapshot-heavy profile (tiny thresholds).

**Out of scope.** The LSM.

**Done when**
- 2,000 seeds across all four profiles: 0 violations, 0 unknown, 0 stuck.
- B11 and B12 are caught.
- In a 10-virtual-minute run, log length never exceeds threshold plus trailing plus one batch.
- A follower restored by InstallSnapshot ends with the same state hash as the leader.
- Reads create no log entries (log growth equals the number of writes plus no-ops and session registrations).
- **Tier A headline**: 10,000 seeds of the headline profile, results committed, README updated.

---

## M7. LSM 1: memtable, WAL, recovery

**Goal.** A storage engine with the final public API that is correct across crashes, even though everything still lives in memory plus a WAL.

**Build**
- `internal/lsm`: `Open`, `Get`, `Apply(batch)`, `NewIterator`, `Close`. Write batch encoding. Sequence numbers.
- Skip list memtable with an ordered iterator. Seeded height generation.
- WAL per memtable, recovery on open.
- The model-based test harness: random operations against the engine and a plain map, with crashes and reopens on CrashFS.

**Out of scope.** SSTables.

**Done when**
- 10,000 random sequences with crashes: 0 differences from the model.
- Sync mode: every batch whose `Apply` returned is present after a crash. No-sync mode: the recovered state is always a prefix of the applied batches.
- Iterator returns keys in order under random inserts and deletes (property test).
- `go test -bench` baseline numbers recorded in `results/`.

---

## M8. LSM 2: SSTables, bloom filters, flush, manifest

**Goal.** Memtables become immutable files on disk, reads find keys across them, and a crash at any point during a flush is safe.

**Build**
- SSTable writer and reader: data blocks, index block, filter block, footer, CRC32C per block. Table iterator.
- Bloom filter: 10 bits per key, 7 probes, FNV-1a with double hashing.
- Flush memtable to L0. Manifest with version edits and the `CURRENT` pointer. File numbering. WAL rotation and deletion after flush.
- Read path across memtable and L0.
- Planted bug B14 (no directory fsync after rename).

**Out of scope.** Compaction (L0 just grows).

**Done when**
- Model test with a 4 KB memtable (hundreds of flushes) and crashes: 0 differences over 10,000 sequences.
- Exhaustive crash-point test: for one flush, crash at every filesystem operation in turn. Every recovery equals the model state from before or after the flush.
- Bloom filter on 1,000,000 keys: 0 false negatives, false positive rate at most 1.2% (theory says 0.82%). Number recorded.
- Flipping any single byte in an SSTable makes reads of that block return a checksum error, never wrong data.
- B14 is caught.

---

## M9. LSM 3: compaction, merging iterator, snapshots

**Goal.** Space and read cost stay bounded, deletes really free space, and a pinned snapshot stays consistent while the engine keeps changing underneath it.

**Build**
- Merging iterator over memtables and tables.
- Leveled compaction: pick, merge, install the edit, delete obsolete files. Tombstone rules. Obsolete file cleanup on open.
- Snapshot pinning by sequence number.
- `MaintenanceStep()`, write stall when L0 is too deep.
- Metrics: write amplification, space amplification, files per level, bloom skips.
- Planted bug B13 (tombstone dropped above the bottom level).

**Out of scope.** Block cache, prefix compression, parallel compaction.

**Done when**
- Model test with overwrites, deletes and snapshots, crashing at any filesystem operation during compaction: 0 differences over 10,000 sequences.
- A snapshot iterator returns exactly the model state at pin time while 10,000 later writes and several compactions happen.
- After every compaction, L1 and below have no overlapping key ranges (asserted).
- Delete every key, compact fully: disk usage drops below 1 MB.
- A point read opens at most `L0 files + number of levels` tables.
- B13 is caught.

---

## M10. LSM as the Raft state machine

**Goal.** Swap the in-memory map for the real engine and rerun everything. The headline now covers the whole stack below the shell.

**Build**
- `LsmSM` implementing `StateMachine`: key prefixes, one write batch per apply (items, sessions, applied index and term), sessions rebuilt from the engine on open.
- Snapshot stream from an LSM iterator. `Restore` into a fresh directory with an atomic pointer switch.
- Restart rule when the engine is ahead of the log. Log truncation driven by `DurableIndex`.
- Simulator runs the full stack on CrashFS with tiny memtables.
- Differential test: the same committed log through `MemSM` and `LsmSM`.

**Out of scope.** Performance.

**Done when**
- Differential test over 1,000 random logs: identical results and identical state hash.
- Crash-point test for the snapshot-install pointer switch.
- **Full-stack headline**: 10,000 seeds, 0 violations, 0 unknown, 0 stuck. Results committed.
- Every planted bug from B01 to B15 is caught on the full stack.
- Median simulated run takes at most 250 ms of wall time. If not, decide open question Q2 with a measurement.

---

## M11. Real cluster

**Goal.** Real processes, real sockets, a client library and a CLI. This is the first milestone with goroutines.

**Build**
- `internal/server`: event loop goroutine, ticker, TCP transport (framing, reconnect, bounded per-peer queues that drop when full), wire codec with a fuzz test, HTTP/JSON API with error mapping, `/status`, `/metrics`, graceful shutdown.
- `cmd/quorumd` with flags for ID, peers, data directory.
- `client/`: sessions, retries with backoff and jitter, leader hints, deadline, `ErrUnknownOutcome`.
- `cmd/quorumctl`: `put`, `get`, `update`, `delete`, `status`. The string condition parser (`--if 'attribute_not_exists(pk)'`). Cut the parser first if time runs short (open question Q3).
- `make cluster` to start three local nodes.

**Out of scope.** Fault injection on real processes.

**Done when**
- `make cluster` then the CLI demo: two concurrent conditional debits on one balance, exactly one succeeds.
- End-to-end test: 10,000 operations from 8 clients across one leader kill, checked by Porcupine: `Ok`.
- Client tests against a fake server: a retry reuses the same `(session, seq)`, hints are followed, the deadline returns `ErrUnknownOutcome`.
- `go test -race ./...` is green. No goroutines leak on shutdown.
- Wire codec round-trips under 60 seconds of fuzzing.

---

## M12. Process-level chaos

**Goal.** Cover what the simulator cannot see: the shell, real fsync, real TCP.

**Build**
- `cmd/quorum-chaos`: starts N `quorumd` processes in temp directories, routes every peer link through an in-process TCP fault proxy (pass, blackhole, delay, reset, per direction).
- Nemesis: SIGKILL and restart, SIGSTOP and SIGCONT (Unix build tag), partitions, delays.
- Workload through the real client library. All timestamps taken in the harness process from the monotonic clock.
- Porcupine check, convergence check, artifact directory on failure (logs, history, visualisation, fault schedule).
- Nightly GitHub Actions workflow.

**Out of scope.** Power-loss emulation (a stretch goal).

**Done when**
- 100 runs (70 with 3 nodes, 30 with 5), 45 seconds each: 0 violations, 0 unknown.
- B01, B03 and B09 are each caught within 20 real-process runs.
- The proxy is tested on its own: a blackholed link passes no bytes, a delayed link delays.
- A failing run leaves everything needed to investigate it in one directory.
- The suite runs on Linux in CI.

---

## M13. Benchmarks and three optimisations

**Goal.** Honest performance numbers, and three optimisations that are each measured and then re-verified by the full fault suite.

**Build**
- `cmd/quorum-bench`: closed-loop and open-loop generators, a hand-written log-linear histogram tested against exact percentiles, workloads W1 to W3, the fsync probe, rig capture, JSON output, `--inject-peer-delay`.
- Failover benchmark (200 leader kills) in `quorum-chaos`.
- Ablations: A1 group commit (batch cap 1 vs natural batching), A2 leader sends AppendEntries before its own fsync completes, A3 LSM WAL off in Raft mode (`DurableIndex` becomes the flushed index).
- LSM measurements (EVAL 7).

**Done when**
- Every table in EVAL 5, 6 and 7 is filled, with raw output committed under `results/`.
- Each optimisation has before and after numbers, and a green 10,000-seed run plus a 15 of 15 planted-bug run on the commit that turns it on.
- The predictions table (EVAL 8) is filled in, including the misses.
- A CPU profile of the leader at peak is committed with the top five hotspots noted.
- The open-loop generator is shown to report queueing delay (a test with an artificially stalled server).

---

## M14. Results, write-up, demo

**Goal.** A repo a stranger can verify in ten minutes.

**Build**
- Final runs on a tagged commit (`v1.0.0`): Tier 1 (10,000 seeds), Tier 2 (100 runs), planted bugs (15 of 15), performance.
- README filled in, results first. DESIGN.md updated wherever reality differed, with pointers to `docs/DECISIONS.md`.
- Cost model recomputed with measured throughput and prices re-checked on the day.
- `docs/FAILURE_LOG.md` cleaned into a README section: "Bugs the harness caught in my own code".
- A 90-second demo script (`make demo`).

**Done when**
- On a fresh clone, the README commands run the unit tests, a 200-seed simulation, one planted-bug detection and the 3-node demo in under 10 minutes.
- Every number in the README links to a file in `results/` at the tagged commit.
- No "TBD" remains in the README.
- The demo script runs in 90 seconds or less.
- Limitations section reviewed against RISKS.md.

---

## M15. Snapshot streaming (after v1.0.0)

**Goal.** Fix the open bug from M13: past a few hundred MB, a follower that fell behind the log never caught up and the leader stalled building snapshots.

**Build**
- A node-level test that reproduces the cascade before any fix.
- Windowed, named snapshot transfers; a transfer keeps its snapshot; the log is kept past any snapshot in flight.
- LsmSM streams raw records from a pinned iterator; the follower writes them into a new engine as they arrive.
- The simulator uses tiny chunks so random faults exercise the transfer.

**Done when**
- The reproduction test passes (it failed on v1.0.0).
- 10,000 seeds and 15 of 15 planted bugs on the commit that ships it.
- W3 runs with the 300,000-item preload EVAL 5.2 asks for, and recovery and snapshot transfer are measured at 1 GB.

---

## M16. Batching on the loop and overload (after v1.1.0)

**Goal.** Explain and fix what the 4-vCPU reference run showed: the same peak as 2 vCPU, a p99 tail of seconds, and a collapse to 0 writes/s at 512 sessions on a slow disk.

**Done when**
- The cause is measured before anything changes (0.99 follower fsyncs per entry).
- Tests that fail before the change: followers batch queued messages; stale requests are not proposed.
- Before and after on one binary with ablation switches, on a fast and a slow disk.
- Real-process campaign green on the shipping code.
- Reference rerun on the 4-vCPU runner (the `bench` workflow): peak 1,809 to 4,445 writes/s.
- After v1.2.0: compaction keeps pace with batched writes (test first; build-VM p99 at peak 651-791 ms to 218-243 ms), and the Raft snapshot bug the next campaign found is fixed, with 10,000 seeds, 15 of 15 and 100 of 100 real-process runs on the fix.

---

## Stretch goals (only after M14)

| # | Idea | Why it is interesting |
|---|---|---|
| S1 | Lease reads, off by default, with a clock-drift fault that makes the checker find a stale read (planted bug B16) | Shows the harness catching a "performance optimisation" that is unsafe |
| S2 | My own small linearizability checker, cross-checked against Porcupine | An independent check on the checker |
| S3 | Prefix scan in the API | The LSM is already ordered |
| S4 | Three small VMs in three zones for an hour | Replaces injected delay with a real network |
| S5 | Block cache and key prefix compression | Classic LSM read-path work with measurable effect |
| S6 | Power-loss emulation for the real-process tier | Closes the SIGKILL gap from M12 |
| S7 | Conformance cases for condition semantics recorded from DynamoDB Local | Backs the "DynamoDB-style" claim with a diff |
| S8 | A TLA+ model of the session and dedup logic | A different kind of evidence from testing |

Not on the list on purpose: dynamic membership and sharding. Both are large, and neither improves the headline.
