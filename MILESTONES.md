# Quorum milestones

Each milestone is one build session. A session ends when every "Done when" box passes and the result is pushed. Tests for each milestone are specified in [TEST_SPEC.md](TEST_SPEC.md). How the numbers are measured is in [EVAL_AND_METRICS.md](EVAL_AND_METRICS.md).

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

Sizes include tests and are estimates.

**Cut lines.** The order is deliberate: the correctness spine comes first, so the project has a defensible headline as early as M6.

- **Stop after M6**: Raft plus checker plus simulator with an in-memory state machine. Already a complete story.
- **Short on time**: do M1 to M6, then M11, a reduced M12 and M13, then M14. The LSM (M7 to M10) becomes "next".
- **M7 to M9 only need M2 and M3** (vfs, CrashFS, wal). They can be built any time after M3 if a change of pace helps.

## How to run a build session

Each chat starts with no memory of the last one. The repo is the handover.

**Kickoff prompt (copy, change the number):**

```
Project: Quorum, build session for milestone(s) M<N> (and M<N+1> if it fits; never more than 2 per session).
Repo: github.com/jsm05/quorum (clone it). Check my portfolio projects memory for context and commit rules.
Read DESIGN.md, then the M<N> sections of MILESTONES.md and TEST_SPEC.md, then docs/PROGRESS.md.
Before writing code: run the baseline (make test) and give me your plan for this session in 10 lines. Wait for my OK.
Then build only the milestone(s) named above. Write the tests from TEST_SPEC first. Keep the code readable, I am learning Go from it.
Done means every "Done when" box passes. Show me the command output.
Commits: one per logical step inside a milestone (tests, implementation, docs), never one giant commit.
Author "Jashan Singh Mehta <71641689+jsm05@users.noreply.github.com>", committed with
git -c commit.gpgsign=false commit, no Co-Authored-By or Claude-Session lines, real timestamps only.
Never rewrite or force-push history.
At the end: update docs/PROGRESS.md, docs/DECISIONS.md and docs/FAILURE_LOG.md, push to main, then STOP.
Give me a short study list: the "Defend it" questions for the milestone(s) just built, the key Go concepts,
and which files and lines to read. I come back the next day for the next ones.
```

**Environment (checked in the chat workspace on 17 Nov 2026):**

```bash
export GOTOOLCHAIN=local GOPROXY=direct GOSUMDB=off
go version    # go1.24.x is installed
```

- The Go module proxy is not reachable from the chat workspace. `GOPROXY=direct` fetches from GitHub, which works for Porcupine (no transitive dependencies).
- Dependencies are vendored (`go mod vendor`) in M1 so later sessions need no network for builds.
- `go.mod` says `go 1.24`. Do not use features newer than that.
- `go test -race` and `go test -fuzz` both work there. `staticcheck` cannot be installed there, so it runs in GitHub Actions only.
- A single command can run for at most 10 minutes, and background jobs are stopped after a reply. Long runs are split into chunks that append to a results file (see EVAL 2.6), or run in GitHub Actions.

**Files every session maintains:**

| File | Purpose |
|---|---|
| `docs/PROGRESS.md` | Milestone status table, what is done, what is next, known issues |
| `docs/DECISIONS.md` | Any decision that differs from DESIGN.md, with the reason |
| `docs/FAILURE_LOG.md` | Every real bug the harness found in my code: seed, symptom, root cause, fix commit. This becomes a README section. |

**Code rules (so I can read and defend it):**

1. No goroutines, locks, wall clock or unseeded randomness inside `raft`, `node`, `kv`, `lsm`, `wal`.
2. Every package has a `doc.go` with a short overview: what it does, what it promises, what it relies on.
3. Comments say why, and point at the source: `// Raft paper 5.4.2: only commit entries from the current term by counting`.
4. Functions stay under about 60 lines. No clever generics. Plain structs and interfaces.
5. Errors are wrapped with context (`fmt.Errorf("replay segment %d: %w", n, err)`). A broken invariant panics with a message that names the invariant.
6. Never iterate a map where order can change behaviour. Sort the keys first.

**After each session (my part, this is where I learn it):**

1. Read the new code top to bottom.
2. Answer that milestone's "Defend it" questions in `docs/DEFEND.md` in my own words, without looking.
3. Break it on purpose: turn on one planted bug, replay the failing seed, and read the Porcupine visualisation until I can explain the violation.
4. Optional: rewrite the suggested function by hand, then diff against the original.

---

## M1. Oracle first

**Goal.** Build the thing that decides right from wrong before there is anything to judge. Prove it can fail a wrong system.

**Build**
- Repo scaffold: `go.mod` (`go 1.24`), vendored Porcupine `v1.3.1`, `Makefile`, `.gitignore`, GitHub Actions workflow (gofmt, vet, staticcheck, `go test -race`).
- `internal/check`: operation types, history recorder (invoke, complete, unknown outcome), the KV model for Porcupine with per-key partitioning, `Check(history)` returning `Ok`, `Illegal` or `Unknown` with a timeout, HTML visualisation written on failure.
- A seeded history generator that drives fake stores with concurrent clients.
- Fake stores: one correct, five broken (stale read, lost write, double apply, effect after response, condition checked on stale state).
- `docs/PROGRESS.md`, `docs/DECISIONS.md`, `docs/FAILURE_LOG.md` created.

**Out of scope.** Any networking, any Raft, any real storage.

**Done when**
- [ ] `make test` passes with `-race`, and CI is green on GitHub.
- [ ] Correct fake: 1,000 of 1,000 generated histories are `Ok`, 0 `Unknown`.
- [ ] Each of the 5 broken fakes is flagged `Illegal` within 100 histories. The table of histories-to-detect is printed and committed.
- [ ] All hand-written golden histories (TEST_SPEC T1.1) give the expected verdict, including the unknown-outcome cases.
- [ ] A failing history writes `out/violation-<seed>.html` that opens in a browser.
- [ ] A 2,000-operation, 8-client, 5-key history checks in under 2 seconds.

**Go to learn**: installing and running the toolchain, modules and vendoring, packages and exported names, structs and methods, interfaces, `any` and type assertions (Porcupine uses them), slices, maps, errors as values, functions as values and closures, table-driven tests, `gofmt` and `go vet`.

**Concepts**: linearizability, histories, sequential specifications, why checking per key is valid, why a timed-out write cannot be dropped.

**Watch / read**
- Matt Holiday, "Go Class" (YouTube playlist), the first 15 or so videos. Or "A Tour of Go" at go.dev/tour if short on time.
- Martin Kleppmann, Cambridge "Distributed Systems" lecture 7.2, "Linearizability" (YouTube).
- Anish Athalye, "Testing Distributed Systems for Linearizability" (blog post by the Porcupine author).

**Defend it**
1. Define linearizability in one sentence. Give a three-operation history that violates it.
2. A write times out. Why must it stay in the history, and how is it represented?
3. Why does the checker's model share no code with the server?
4. Checking linearizability is NP-hard. Why is it still fast enough here?

**Rewrite by hand**: the model's `Step` function.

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
- [ ] 100 seeds run twice each give identical trace hashes. Different seeds give different hashes.
- [ ] CrashFS tests pass: unsynced data is lost, synced data survives, a rename without a directory fsync is lost, a torn tail is produced when asked.
- [ ] The naive primary-backup store is flagged within 50 seeds, and `--replay <seed>` reproduces the identical violation.
- [ ] The single-node store passes 200 seeds with network faults.
- [ ] Simulator throughput is at least 200,000 events per second in the chat workspace.

**Go to learn**: interfaces for dependency injection, `container/heap`, `math/rand/v2` with explicit seeded sources, why map iteration order is random, `io.Reader` and `io.Writer`, the `os` file API, `errors.Is` and `errors.As`, `slices.Sort`.

**Concepts**: partial failure, asynchronous networks, what fsync does and does not promise, deterministic simulation testing.

**Watch / read**
- Will Wilson, "Testing Distributed Systems w/ Deterministic Simulation" (Strange Loop 2014, YouTube). The FoundationDB talk. Watch this before the session.
- Dan Luu, "Files are hard" (blog post).

**Defend it**
1. Why is the simulator single-threaded?
2. What exactly does CrashFS forget on a crash, and which real-world event is that modelling?
3. Name two kinds of bug the simulator cannot find.
4. How do you know two runs of the same seed are really identical?

**Rewrite by hand**: the event queue (push, pop, tie-breaking).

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
- [ ] 1,000 seeds of the election profile: 0 violations of INV-1 and INV-6.
- [ ] In every seed, a leader exists within 5 virtual seconds of the final heal.
- [ ] A node isolated for 30 virtual seconds rejoins without changing the leader or the term (PreVote test).
- [ ] B05 and B15 are caught. Seeds-to-detect recorded.
- [ ] WAL fuzzing for 60 seconds finds no crash. WAL crash test: 5,000 random sequences with crashes match the model.

**Go to learn**: constants with `iota`, `switch`, pointer and value receivers, zero values, `encoding/binary`, `hash/crc32`, byte slices (append, slicing, copying, the aliasing trap), fuzz tests, build tags.

**Concepts**: terms, election safety, split votes and randomized timeouts, PreVote, what must be on disk before a node answers and why.

**Watch / read**
- MIT 6.824 (2020, YouTube) lecture 6, "Fault Tolerance: Raft (1)".
- Diego Ongaro's Raft lecture from the Raft user study (YouTube), first half.
- The Raft paper, sections 5.1 and 5.2. The interactive visualisation at raft.github.io.

**Defend it**
1. Why must `votedFor` be fsynced before the vote is sent? Describe the failure if it is not.
2. Walk through a split vote and how it resolves.
3. What does PreVote prevent? Draw the scenario.
4. How does the WAL tell a torn write from corruption, and where is that rule imperfect?

**Rewrite by hand**: the function that decides whether to grant a vote.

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
- [ ] 2,000 seeds of crash and partition profiles: 0 invariant violations.
- [ ] After quiesce, all nodes hold identical committed logs in every seed.
- [ ] B04, B06, B07, B08 are caught by random seeds or, for B04, at minimum by the scripted Figure 8 test. Which one caught it is recorded honestly.
- [ ] A follower 10,000 entries behind with 5 conflicting terms catches up in fewer than 30 round trips.
- [ ] No committed entry is ever truncated (asserted in code, never fires).

**Go to learn**: slices in depth (length, capacity, reslicing bugs), maps of structs, `fmt.Stringer` for debug output, `t.Helper` and subtests, when to panic and when to return an error.

**Concepts**: log matching, commit index, leader completeness, Figure 8.

**Watch / read**
- MIT 6.824 (2020) lecture 7, "Fault Tolerance: Raft (2)".
- Raft paper sections 5.3 and 5.4. Read Figure 8 until it is boring.
- Jon Gjengset, "Students' Guide to Raft" (blog post).

**Defend it**
1. Explain Figure 8 and the rule that fixes it.
2. Why can a follower's uncommitted entries be deleted, but committed ones never?
3. Why does a leader only count itself toward a quorum after its own fsync?
4. What is the no-op entry for?

**Rewrite by hand**: the follower's AppendEntries handler.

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
- [ ] 1,000 seeds of the mixed profile: 0 violations, 0 unknown verdicts, 0 stuck runs.
- [ ] Median run completes at least 500 operations with a definite outcome (the zero is not vacuous).
- [ ] B01, B02, B03, B09, B10 are caught. Seeds-to-detect table committed to `results/`.
- [ ] Condition evaluator passes at least 60 table cases. Command decoder fuzzed for 60 seconds.
- [ ] Log-witness check and Porcupine agree on every seed.
- [ ] README results table gets its first row, labelled "in-memory state machine, no snapshots".

**Go to learn**: `encoding/json` and struct tags, sum types with an interface and a type switch, recursion over a tree, sentinel errors, small helper generics if they make things clearer.

**Concepts**: state machine replication, at-least-once vs exactly-once, time-of-check to time-of-use races, why the dedup table must be replicated state.

**Watch / read**
- Raft thesis section 6.3, "Implementing linearizable semantics".
- MIT 6.824 (2020) lecture 8, "Zookeeper", for the linearizability discussion.
- Martin Kleppmann, Cambridge "Distributed Systems" lecture 6.2, "Raft".

**Defend it**
1. Why evaluate the condition at apply time and not when the request reaches the leader?
2. A client times out and retries. Both attempts end up in the log. What happens at apply?
3. Why is the session table part of the replicated state and not kept in the leader's memory?
4. What does `ErrUnknownOutcome` mean, and why is returning it more honest than retrying forever?

**Rewrite by hand**: the session dedup decision (the four-row table in DESIGN 8.3).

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
- [ ] 2,000 seeds across all four profiles: 0 violations, 0 unknown, 0 stuck.
- [ ] B11 and B12 are caught.
- [ ] In a 10-virtual-minute run, log length never exceeds threshold plus trailing plus one batch.
- [ ] A follower restored by InstallSnapshot ends with the same state hash as the leader.
- [ ] Reads create no log entries (log growth equals the number of writes plus no-ops and session registrations).
- [ ] **Tier A headline**: 10,000 seeds of the headline profile, results committed, README updated.

**Go to learn**: streaming with `io.Reader` and `io.Writer`, `bufio`, atomic file replacement with `os.Rename`, `defer` and cleanup order, error wrapping with `%w`.

**Concepts**: log compaction, InstallSnapshot, read-only queries, CheckQuorum, why a new leader needs to commit a no-op before it can answer reads.

**Watch / read**
- Raft paper section 7 (log compaction). Raft thesis section 6.4 (read-only queries).
- John Ousterhout, "Designing for Understandability: The Raft Consensus Algorithm" (YouTube).

**Defend it**
1. Why does ReadIndex need a heartbeat round? What goes wrong without it?
2. What breaks if the session table is left out of the snapshot?
3. A node crashes halfway through installing a snapshot. What state is it in after restart?
4. ReadIndex vs leases: what does each assume, and why did I pick ReadIndex?

**Rewrite by hand**: the leader's ReadIndex path.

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
- [ ] 10,000 random sequences with crashes: 0 differences from the model.
- [ ] Sync mode: every batch whose `Apply` returned is present after a crash. No-sync mode: the recovered state is always a prefix of the applied batches.
- [ ] Iterator returns keys in order under random inserts and deletes (property test).
- [ ] `go test -bench` baseline numbers recorded in `results/`.

**Go to learn**: `bytes.Compare`, benchmarks with `testing.B`, `sync.RWMutex`, designing a small public API, iterators as interfaces.

**Concepts**: write-ahead logging, memtables, why LSM writes are sequential, atomic batches.

**Watch / read**
- CMU 15-445 (Andy Pavlo, YouTube), the database storage lectures that cover log-structured storage.
- Kleppmann, "Designing Data-Intensive Applications", chapter 3, the SSTables and LSM-trees part.
- Alex Chi, "LSM in a Week" (mini-lsm, online book, Rust). Good pictures even if the code is Rust.

**Defend it**
1. Why a skip list and not a sorted slice or a hash map?
2. What exactly is lost if the process dies between the WAL append and the fsync?
3. Why does a batch need to be atomic for Quorum specifically?

**Rewrite by hand**: skip list insert and search.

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
- [ ] Model test with a 4 KB memtable (hundreds of flushes) and crashes: 0 differences over 10,000 sequences.
- [ ] Exhaustive crash-point test: for one flush, crash at every filesystem operation in turn. Every recovery equals the model state from before or after the flush.
- [ ] Bloom filter on 1,000,000 keys: 0 false negatives, false positive rate at most 1.2% (theory says 0.82%). Number recorded.
- [ ] Flipping any single byte in an SSTable makes reads of that block return a checksum error, never wrong data.
- [ ] B14 is caught.

**Go to learn**: varints in `encoding/binary`, `io.ReaderAt`, `hash/fnv`, bit operations, `sort.Search`, file handle lifetime.

**Concepts**: SSTable layout, bloom filter maths, atomic install through a manifest, why directories need fsync too.

**Watch / read**
- The LevelDB implementation notes (`doc/impl.md` in the LevelDB repo) and its table format doc.
- Any clear bloom filter explainer video, then derive the false positive formula yourself.

**Defend it**
1. Show why 10 bits per key and 7 hash functions give about 1% false positives.
2. Why does replacing `CURRENT` need a directory fsync?
3. Why can a bloom filter never give a false negative, and how did I test that?
4. Why must the bloom hash be stable across process restarts? (What would Go's `maphash` do?)

**Rewrite by hand**: bloom filter add and may-contain.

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
- [ ] Model test with overwrites, deletes and snapshots, crashing at any filesystem operation during compaction: 0 differences over 10,000 sequences.
- [ ] A snapshot iterator returns exactly the model state at pin time while 10,000 later writes and several compactions happen.
- [ ] After every compaction, L1 and below have no overlapping key ranges (asserted).
- [ ] Delete every key, compact fully: disk usage drops below 1 MB.
- [ ] A point read opens at most `L0 files + number of levels` tables.
- [ ] B13 is caught.

**Go to learn**: `container/heap` again, ownership and reference counting patterns, a background worker with a goroutine and channels (for production mode), `context`.

**Concepts**: compaction strategies, read, write and space amplification, tombstones, multi-version snapshots.

**Watch / read**
- RocksDB wiki pages on leveled compaction and on universal compaction.
- Pebble's documentation on how it differs from RocksDB.

**Defend it**
1. Why can a tombstone only be dropped at the bottom level?
2. What is my write amplification, and what would I change to lower it?
3. Leveled vs size-tiered: what did my choice cost?
4. How does a snapshot stay valid while compaction deletes files?

**Rewrite by hand**: the merging iterator's `Next`.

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
- [ ] Differential test over 1,000 random logs: identical results and identical state hash.
- [ ] Crash-point test for the snapshot-install pointer switch.
- [ ] **Full-stack headline**: 10,000 seeds, 0 violations, 0 unknown, 0 stuck. Results committed.
- [ ] Every planted bug from B01 to B15 is caught on the full stack.
- [ ] Median simulated run takes at most 250 ms of wall time. If not, decide open question Q2 with a measurement.

**Go to learn**: swapping implementations behind an interface, package boundaries, profiling the simulator with `pprof`.

**Concepts**: how a replicated log and a storage engine recover together, idempotent apply.

**Defend it**
1. The node crashes after the engine applied entry 500 but before anything else noticed. What happens on restart?
2. Why is there no separate snapshot file?
3. Why is the log only truncated up to the engine's durable index?

**Rewrite by hand**: the restart reconciliation between engine and log.

---

## M11. Real cluster

**Goal.** Real processes, real sockets, a client library and a CLI. This is the first milestone with goroutines.

**Build**
- `internal/server`: event loop goroutine, ticker, TCP transport (framing, reconnect, bounded per-peer queues that drop when full), wire codec with a fuzz test, HTTP/JSON API with error mapping, `/status`, `/metrics`, graceful shutdown.
- `cmd/quorumd` with flags for ID, peers, data directory.
- `client/`: sessions, retries with backoff and jitter, leader hints, deadline, `ErrUnknownOutcome`.
- `cmd/quorumctl`: `put`, `get`, `update`, `delete`, `status`. The string condition parser (`--if 'attribute_not_exists(pk)'`). Cut the parser first if the session runs long (open question Q3).
- `make cluster` to start three local nodes.

**Out of scope.** Fault injection on real processes.

**Done when**
- [ ] `make cluster` then the CLI demo: two concurrent conditional debits on one balance, exactly one succeeds.
- [ ] End-to-end test: 10,000 operations from 8 clients across one leader kill, checked by Porcupine: `Ok`.
- [ ] Client tests against a fake server: a retry reuses the same `(session, seq)`, hints are followed, the deadline returns `ErrUnknownOutcome`.
- [ ] `go test -race ./...` is green. No goroutines leak on shutdown.
- [ ] Wire codec round-trips under 60 seconds of fuzzing.

**Go to learn**: goroutines, channels, `select`, `context` for cancellation and timeouts, `net` and `net/http`, `sync.WaitGroup`, `flag`, `log/slog`, graceful shutdown, the race detector.

**Concepts**: backpressure, head-of-line blocking, connection handling, why Raft tolerates dropped messages.

**Watch / read**
- Rob Pike, "Go Concurrency Patterns" (Google I/O 2012, YouTube).
- Sameer Ajmani, "Advanced Go Concurrency Patterns" (Google I/O 2013, YouTube).
- Matt Holiday, "Go Class", the concurrency videos.

**Defend it**
1. Why one event-loop goroutine instead of a mutex around the Raft state?
2. Where does group commit happen in my code? Point at the line.
3. What happens to a request when the proposal queue is full, and why is that better than queueing?
4. Why can the transport drop a message without breaking anything?

**Rewrite by hand**: the event loop's `select`.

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
- [ ] 100 runs (70 with 3 nodes, 30 with 5), 45 seconds each: 0 violations, 0 unknown.
- [ ] B01, B03 and B09 are each caught within 20 real-process runs.
- [ ] The proxy is tested on its own: a blackholed link passes no bytes, a delayed link delays.
- [ ] A failing run leaves everything needed to investigate it in one directory.
- [ ] The suite runs on Linux in CI.

**Go to learn**: `os/exec`, signals, build tags per operating system, proxying with `io.Copy`, monotonic time, temp directories, `sync/atomic`.

**Concepts**: what `kill -9` tests and what it does not, the Jepsen method.

**Watch / read**
- Any Kyle Kingsbury Jepsen talk (YouTube), then one written Jepsen analysis of a Raft-based system at jepsen.io.

**Defend it**
1. What does SIGKILL not test that a power cut would? Where is that covered instead?
2. The proxy sits on TCP. Which network faults can it not produce, and where are those covered?
3. Why are all client timestamps taken in one process?
4. Simulation found nothing and real processes found nothing. What am I still not entitled to claim?

---

## M13. Benchmarks and three optimisations

**Goal.** Honest performance numbers, and three optimisations that are each measured and then re-verified by the full fault suite.

**Build**
- `cmd/quorum-bench`: closed-loop and open-loop generators, a hand-written log-linear histogram tested against exact percentiles, workloads W1 to W3, the fsync probe, rig capture, JSON output, `--inject-peer-delay`.
- Failover benchmark (200 leader kills) in `quorum-chaos`.
- Ablations: A1 group commit (batch cap 1 vs natural batching), A2 leader sends AppendEntries before its own fsync completes, A3 LSM WAL off in Raft mode (`DurableIndex` becomes the flushed index).
- LSM measurements (EVAL 7).

**Done when**
- [ ] Every table in EVAL 5, 6 and 7 is filled, with raw output committed under `results/`.
- [ ] Each optimisation has before and after numbers, and a green 10,000-seed run plus a 15 of 15 planted-bug run on the commit that turns it on.
- [ ] The predictions table (EVAL 8) is filled in, including the misses.
- [ ] A CPU profile of the leader at peak is committed with the top five hotspots noted.
- [ ] The open-loop generator is shown to report queueing delay (a test with an artificially stalled server).

**Go to learn**: `pprof` for CPU and allocations, `time.Ticker` limits, atomic counters, reducing allocations, escape analysis basics, the garbage collector and `GOGC`.

**Concepts**: closed vs open loop load, coordinated omission, tail latency, group commit.

**Watch / read**
- Gil Tene, "How NOT to Measure Latency" (YouTube). Watch before the session.
- Raft thesis section 10.2 on performance.

**Defend it**
1. What is coordinated omission, and how does my generator avoid it?
2. Where does a write spend its time at p50 and at p99?
3. Why is 5-node throughput lower than 3-node? What did I predict?
4. After turning the LSM WAL off, what makes that safe? What would break if the log were truncated too early?

---

## M14. Results, write-up, demo

**Goal.** A repo a stranger can verify in ten minutes, and a project I can defend for an hour.

**Build**
- Final runs on a tagged commit (`v1.0.0`): Tier 1 (10,000 seeds), Tier 2 (100 runs), planted bugs (15 of 15), performance.
- README filled in, results first. DESIGN.md updated wherever reality differed, with pointers to `docs/DECISIONS.md`.
- Cost model recomputed with measured throughput and prices re-checked on the day.
- `docs/FAILURE_LOG.md` cleaned into a README section: "Bugs the harness caught in my own code".
- 90-second demo recorded from the script in README.
- `docs/DEFEND.md` complete. Three resume bullets drafted.

**Done when**
- [ ] On a fresh clone, the README commands run the unit tests, a 200-seed simulation, one planted-bug detection and the 3-node demo in under 10 minutes.
- [ ] Every number in the README links to a file in `results/` at the tagged commit.
- [ ] No "TBD" remains in the README.
- [ ] The demo is 90 seconds or less.
- [ ] Limitations section reviewed against RISKS.md.

---

## M15. Snapshot streaming (after v1.0.0)

**Goal.** Fix the open bug from M13: past a few hundred MB, a follower that fell behind the log never caught up and the leader stalled building snapshots.

**Build**
- A node-level test that reproduces the cascade before any fix.
- Windowed, named snapshot transfers; a transfer keeps its snapshot; the log is kept past any snapshot in flight.
- LsmSM streams raw records from a pinned iterator; the follower writes them into a new engine as they arrive.
- The simulator uses tiny chunks so random faults exercise the transfer.

**Done when**
- [x] The reproduction test passes (it failed on v1.0.0).
- [x] 10,000 seeds and 15 of 15 planted bugs on the commit that ships it.
- [x] W3 runs with the 300,000-item preload EVAL 5.2 asks for, and recovery and snapshot transfer are measured at 1 GB.

---

## M16. Batching on the loop and overload (after v1.1.0)

**Goal.** Explain and fix what the 4-vCPU reference run showed: the same peak as 2 vCPU, a p99 tail of seconds, and a collapse to 0 writes/s at 512 sessions on a slow disk.

**Done when**
- [x] The cause is measured before anything changes (0.99 follower fsyncs per entry).
- [x] Tests that fail before the change: followers batch queued messages; stale requests are not proposed.
- [x] Before and after on one binary with ablation switches, on a fast and a slow disk.
- [x] Real-process campaign green on the shipping code.
- [x] Reference rerun on the 4-vCPU runner (the `bench` workflow): peak 1,809 to 4,445 writes/s.

---

## Stretch goals (only after M14)

| # | Idea | Why it is interesting |
|---|---|---|
| S1 | Lease reads, off by default, with a clock-drift fault that makes the checker find a stale read (planted bug B16) | Shows the harness catching a "performance optimisation" that is unsafe |
| S2 | My own small linearizability checker, cross-checked against Porcupine | Proves I understand the algorithm, not just the library |
| S3 | Prefix scan in the API | The LSM is already ordered |
| S4 | Three small VMs in three zones for an hour | Replaces injected delay with a real network |
| S5 | Block cache and key prefix compression | Classic LSM read-path work with measurable effect |
| S6 | Power-loss emulation for the real-process tier | Closes the SIGKILL gap from M12 |
| S7 | Conformance cases for condition semantics recorded from DynamoDB Local | Backs the "DynamoDB-style" claim with a diff |
| S8 | A TLA+ model of the session and dedup logic | A different kind of evidence from testing |

Not on the list on purpose: dynamic membership and sharding. Both are large, and neither improves the headline.
