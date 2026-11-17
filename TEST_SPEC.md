# Quorum test spec

What has to pass before each milestone counts as done. Milestones are in [MILESTONES.md](MILESTONES.md). How headline numbers are measured is in [EVAL_AND_METRICS.md](EVAL_AND_METRICS.md).

The idea that repeats everywhere: **test the implementation against something simpler that is obviously right.** The LSM against a map. The WAL against a slice. The cluster against a sequential model. And test the tester against systems that are deliberately wrong.

## 1. How tests are organised

| Kind | Where | Runs | Budget |
|---|---|---|---|
| Unit and table tests | next to the code, `_test.go` | every push | whole suite under 90 s with `-race` |
| Model-based tests | `internal/wal`, `internal/lsm`, `internal/kv` | every push (reduced count), nightly (full count) | |
| Fuzz tests | decoders and parsers | 60 s each at milestone time, corpus committed | |
| Simulation, Tier 1 | `quorum-sim` | 500 seeds per push, 2,000 nightly, 10,000 for a headline | 200 seeds under 2 min |
| Real processes, Tier 2 | `quorum-chaos` | 20 runs nightly, 100 for a headline | |
| Planted bugs | build tag `quorum_bugs` | nightly and for every headline | |

Commands:

```bash
make test                    # unit, table, model tests with -race
make sim SEEDS=1-200         # Tier 1
make sim-replay SEED=48213   # replay one seed with full trace
make bugs                    # every planted bug must be caught
make chaos RUNS=20           # Tier 2
make headline                # the full run behind the README numbers
```

**Regression rule.** Any seed that ever finds a real bug is appended to `testdata/regression_seeds.txt` and runs on every push from then on. The bug is written up in `docs/FAILURE_LOG.md`.

**Count scaling.** Counts in this document (10,000 sequences, 1,000 seeds) are the milestone and nightly numbers. Per-push CI runs a tenth of each.

## 2. Invariants

Checked by the simulator after every event unless noted. A violation stops the run and prints the seed.

| ID | Invariant | Source |
|---|---|---|
| INV-1 | Election safety: at most one leader per term. | Raft paper Fig. 3 |
| INV-2 | Leader append-only: a leader never overwrites or deletes entries in its own log. | Raft paper Fig. 3 |
| INV-3 | Log matching: if two logs hold an entry with the same index and term, they are identical up to that index. | Raft paper Fig. 3 |
| INV-4 | Leader completeness: an entry committed in term T is in the log of every leader of a later term. | Raft paper Fig. 3 |
| INV-5 | State machine safety: no two nodes apply different commands at the same index. | Raft paper Fig. 3 |
| INV-6 | Monotonic state: term, commit index and applied index never go backwards on a node, including across restarts. A node's vote never changes within a term. | |
| INV-7 | Durability: every write acknowledged to a client is in the committed log of every node after quiesce. | DESIGN G3 |
| INV-8 | Self-quorum: a leader's own match index never exceeds what it has fsynced. | DESIGN 8.1 |
| INV-9 | Exactly-once: each `(session, seq)` changes state at most once in the canonical applied sequence. | DESIGN 8.3 |
| INV-10 | Convergence: after quiesce, all nodes have the same applied index and the same state hash. | |
| INV-11 | Snapshot consistency: state restored from a snapshot at index `i` equals the state from replaying the canonical log up to `i`. | |
| INV-12 | Log coverage: a node's first log index is at most its state machine's durable index plus one. | DESIGN 8.4 |

The **canonical committed log** is kept by the simulator: for each index, the first entry any node applied there. Every later application at that index must match.

**Liveness checks** (end of each run, after the final heal):

- A leader exists within 5 virtual seconds.
- Every client operation in flight finishes within its deadline.
- INV-10 holds within 15 virtual seconds.

A run that fails a liveness check is a **stuck run**. It is reported separately from linearizability violations and investigated the same way.

## 3. Fault catalog and profiles

| ID | Fault | Tier 1 (sim) | Tier 2 (real) |
|---|---|---|---|
| F1 | Crash at a random filesystem-operation crash point, lose everything not fsynced, restart later | yes | SIGKILL (does not lose page cache, see note) |
| F2 | Torn tail: part of the last unsynced write survives | yes | no |
| F3 | Unsynced directory operations lost (create, rename) | yes | no |
| F4 | Partition into majority and minority | yes | proxy |
| F5 | Isolate the leader | yes | proxy |
| F6 | One-way partition | yes | proxy |
| F7 | Bridge partition (A-B and B-C connected, A-C cut) | yes | proxy |
| F8 | Message drop, up to 20% per link | yes | as connection resets |
| F9 | Delay spikes and reordering | yes | delay only (TCP keeps order) |
| F10 | Message duplication, up to 5% | yes | no |
| F11 | Process pause, then resume with a stale view | yes | SIGSTOP / SIGCONT (Unix) |
| F12 | Clock drift, tick rate up to 20% fast or slow per node | yes | no |

**Note on SIGKILL.** Killing a process does not lose data the kernel already accepted, so Tier 2 does not test missing fsyncs. Only CrashFS in Tier 1 does. This is stated in the README next to the numbers.

The nemesis may take down more than `f` nodes at once. Safety must hold anyway. Every schedule ends with "heal everything, restart everything".

**Profiles**

| Profile | What it stresses |
|---|---|
| `election` | No client load. Crashes and partitions only. Used in M3. |
| `mixed` | All faults, uniform. |
| `crash-heavy` | F1 to F3 every 0.5 to 2 virtual seconds. |
| `partition-heavy` | F4 to F7 and F11, changing every 1 to 3 virtual seconds. |
| `snapshot-heavy` | Snapshot threshold of 50 entries, trailing 10, 4 KB memtables, plus crashes. Forces snapshots, InstallSnapshot, flushes and compactions. |
| `headline` | 70% mixed, 10% each of the other three. Defined exactly in EVAL 2.2. |

## 4. Checker workload and model

**Workload.** 8 clients, 5 keys with a skew (one hot key gets half the traffic). Each item has one integer attribute `v`.

| Operation | Maps to | Possible outputs | Share |
|---|---|---|---|
| `Get(k)` | `GetItem` | found with `v`, or not found | 30% |
| `Put(k, x)` | `PutItem`, `x` unique per operation | ok | 15% |
| `PutIfAbsent(k, x)` | `PutItem` if `attribute_not_exists` | ok, condition failed | 10% |
| `Cas(k, old, new)` | `UpdateItem` set `v = new` if `v = old` | ok, condition failed | 15% |
| `Debit(k, n)` | `UpdateItem` add `-n` if `v >= n`, return new value | ok with new `v`, condition failed | 15% |
| `Credit(k, n)` | `UpdateItem` add `n`, return new value | ok with new `v` | 10% |
| `Delete(k)` / `DeleteIfExists(k)` | `DeleteItem` | ok, condition failed | 5% |

Unique values on `Put` make stale reads easy to see. `Cas` uses the last value that client observed, so roughly half succeed. `Debit` and `PutIfAbsent` are not idempotent, so a double apply or a false condition failure on retry is visible.

**Model.** State is one item per key (absent, or an integer). Histories are partitioned by key, which is valid because linearizability is a local property. The model is written separately from `internal/kv` and must not import it.

**Unknown outcomes.** A write whose client hit its deadline is recorded with its return time set to the end of the history and its output set to `unknown`. The model accepts it and applies its effect if its condition holds in the state where the checker places it. A write that never happened is equivalent to one placed at the very end, where nothing observes it. Reads with unknown outcome are dropped, since they change nothing.

**Timestamps.** Tier 1 uses virtual time plus the event sequence number. Tier 2 stamps invoke before sending and return after receiving, in one process, from the monotonic clock. Both widen the interval, which can hide a violation but can never invent one.

**Verdicts.** `Ok`, `Illegal`, or `Unknown` (checker hit its 60 s limit). `Unknown` is never counted as a pass.

**Log-witness cross-check (Tier 1 only).** Replay the canonical committed log through the model. For every write with a definite outcome, the client-observed output must equal the replayed output, and if write A returned before write B was invoked then A's index is lower than B's. This is a second, independent linearizability check for writes, linear in history size, and it points at the exact log index when something is wrong.

## 5. Planted bugs

Each is a switch in `internal/bugs`, compiled only with the build tag `quorum_bugs`. In a normal build the switches are constants set to false. For each bug, `make bugs` runs seeds until the harness reports a failure or the budget (20,000 seeds) runs out.

| ID | Bug | Available from | Expected to be caught by |
|---|---|---|---|
| B01 | Leader answers reads from local state without confirming leadership | M5 | Porcupine |
| B02 | Followers answer reads | M5 | Porcupine |
| B03 | Leader acknowledges a write after its local append, before commit | M5 | Porcupine, INV-7 |
| B04 | Leader commits old-term entries by counting replicas (Figure 8) | M4 | INV-4, INV-5, scripted test T4.2 |
| B05 | Vote granted without persisting it first | M3 | INV-1 |
| B06 | Follower acknowledges entries before fsync | M4 | INV-7, INV-4 |
| B07 | Vote granted without the log up-to-date check | M4 | INV-4 |
| B08 | Conflicting suffix not truncated | M4 | INV-3 |
| B09 | Session dedup disabled | M5 | INV-9, Porcupine |
| B10 | Condition evaluated at propose time on the leader | M5 | Porcupine, log-witness |
| B11 | Session table left out of snapshots | M6 | INV-9, INV-11 |
| B12 | ReadIndex served before the leader commits an entry in its term | M6 | Porcupine |
| B13 | Compaction drops a tombstone above the bottom level | M9 | LSM model test, INV-10 |
| B14 | No directory fsync after renaming `CURRENT` | M8 | LSM crash test |
| B15 | WAL replay continues past a bad checksum | M3 | WAL crash test |
| B16 (stretch) | Lease reads under clock drift | S1 | Porcupine |

**Reporting.** For each bug: caught or not, by which check, and seeds-to-first-detection. A bug caught only by a scripted test and not by random seeds is reported as exactly that. If a planted bug is not caught at all, that is a finding about the harness and goes in the README, not under the rug.

## 6. Tests per milestone

Type key: U unit or table, M model-based, F fuzz, S simulation, E end to end with real processes or sockets.

### M1. Oracle first

| ID | Type | Test | Pass when |
|---|---|---|---|
| T1.1 | U | Golden histories, hand-written (list below) | Every verdict matches |
| T1.2 | S | 1,000 generated histories from the correct fake | 1,000 `Ok`, 0 `Unknown` |
| T1.3 | S | Five broken fakes | Each flagged within 100 histories |
| T1.4 | U | Model `Step` for every operation against every kind of state | Table passes |
| T1.5 | U | Checker speed on a 2,000-operation, 8-client, 5-key history | Under 2 s |
| T1.6 | U | Visualisation written on failure | File exists and is valid HTML |
| T1.7 | U | Recorder rejects a double completion and keeps timestamps strictly increasing | Passes |

Golden histories for T1.1:

| Case | Verdict |
|---|---|
| Sequential put then get of the same value | Ok |
| Get returns the old value after a put has completed | Illegal |
| Get concurrent with a put returns either value | Ok |
| Get returns a value nobody wrote | Illegal |
| Two `Cas` from the same old value both succeed | Illegal |
| Balance 5, two `Debit(3)` both succeed | Illegal |
| Two concurrent `PutIfAbsent` on an absent key both succeed | Illegal |
| `PutIfAbsent` fails on a key that was provably absent | Illegal |
| Unknown-outcome put, a later get sees it | Ok |
| Unknown-outcome put, no get ever sees it | Ok |
| Unknown-outcome put is seen, then the old value is seen again with no write in between | Illegal |
| Non-overlapping operations on different keys, any order | Ok |
| Get concurrent with a delete returns found or not found | Ok |

### M2. Deterministic simulator

| ID | Type | Test | Pass when |
|---|---|---|---|
| T2.1 | S | 100 seeds, each run twice | Trace hashes identical |
| T2.2 | S | 100 different seeds | Trace hashes all differ |
| T2.3 | U | CrashFS: unsynced write lost, synced write kept, unsynced create lost, unsynced rename lost, torn tail on request | All pass |
| T2.4 | U | Crash-point hook: crash at the k-th operation | Later calls fail, restart shows only durable state |
| T2.5 | U | Network: delay bounds, partition blocks both ways, one-way blocks one way, duplication delivers twice, drop rate matches the seed | All pass |
| T2.6 | U | Virtual clock: timers fire in order, ties broken by insertion order | Passes |
| T2.7 | S | Naive primary-backup store | Flagged within 50 seeds, replay gives the same hash and verdict |
| T2.8 | S | Single-node store, 200 seeds with network faults | All `Ok` |
| T2.9 | S | Nemesis coverage over 100 seeds | Every fault F1 to F12 occurs, every schedule ends healed |
| T2.10 | U | Simulator speed | At least 200,000 events/s |

### M3. WAL and Raft elections

| ID | Type | Test | Pass when |
|---|---|---|---|
| T3.1 | U | WAL append and replay round trip, across segment rotation | Records equal |
| T3.2 | U | Truncate the last record at every byte offset | Replay returns exactly the complete prefix |
| T3.3 | U | Corrupt a record in a non-final segment | Open fails with a clear error |
| T3.4 | M | WAL vs slice model, 5,000 random sequences with crashes | Every synced record present, nothing extra, order kept |
| T3.5 | F | WAL record decoder | 60 s, no panic |
| T3.6 | U | Prefix deletion removes whole segments only, replay still correct | Passes |
| T3.7 | U | A later record for an index overrides an earlier one on replay | Passes |
| T3.8 | U | Vote granting table (term, existing vote, log freshness) | Table passes |
| T3.9 | S | Clean start, 3 and 5 nodes | Leader within twice the maximum election timeout |
| T3.10 | S | 1,000 seeds, `election` profile | 0 violations of INV-1, INV-6 |
| T3.11 | S | Liveness after final heal | Leader within 5 virtual seconds in every seed |
| T3.12 | S | Node isolated 30 virtual seconds, then rejoins | Leader and term unchanged |
| T3.13 | S | Restart | Term and vote survive |
| T3.14 | S | Driver ordering | No message is sent that depends on state not yet fsynced |
| T3.15 | S | Planted B05, B15 | Both caught |
| T3.16 | U | `make lint-core`: core packages contain no `go` statement, no wall clock, no global random source, no direct `os` or `net` import | Passes, and fails on a deliberately bad fixture |

### M4. Raft log replication

| ID | Type | Test | Pass when |
|---|---|---|---|
| T4.1 | U | Raft paper Figure 7: followers (a) to (f) against the leader's log | All six converge to the leader's log |
| T4.2 | S | Raft paper Figure 8 as a scripted schedule | Correct code never commits the old-term entry by counting. With B04, an invariant fires. |
| T4.3 | U | Commit needs a majority and a current-term entry | Table passes |
| T4.4 | S | 2,000 seeds, `crash-heavy` and `partition-heavy` | 0 violations of INV-2 to INV-8, INV-10 |
| T4.5 | S | Follower 10,000 entries behind with 5 conflicting terms | Caught up in under 30 round trips |
| T4.6 | S | Crash at every filesystem operation during one append batch | Invariants hold after each restart |
| T4.7 | U | Duplicate and reordered AppendEntries | Idempotent, log unchanged by stale messages |
| T4.8 | S | INV-8 with slow leader fsync | Never violated |
| T4.9 | S | New leader appends a no-op, then earlier-term entries commit | Passes |
| T4.10 | S | Planted B04, B06, B07, B08 | All caught, detection method recorded |

### M5. KV state machine, conditional writes, sessions

| ID | Type | Test | Pass when |
|---|---|---|---|
| T5.1 | U | Condition evaluator, at least 60 cases: missing attribute, type mismatch (false), every comparison, `AND` / `OR` / `NOT`, nesting, depth limit | Table passes |
| T5.2 | U | Updates: `Set`, `Add` on a missing attribute starts from 0, `Add` on a string is an error with no state change, integer overflow is an error with no state change, `Remove` of a missing attribute is a no-op, size limit enforced | Table passes |
| T5.3 | U, F | Command encode and decode, unknown version rejected | Round trip, 60 s fuzz, no panic |
| T5.4 | U | Session table: the four cases in DESIGN 8.3, deterministic LRU eviction, `SessionExpired` | Passes |
| T5.5 | U | Apply the same log to two fresh state machines, 100 times | Identical state hash and results every time |
| T5.6 | M | `MemSM` vs the checker model on random single-client sequences | Results equal (two independent implementations agree) |
| T5.7 | S | 1,000 seeds, `mixed` | 0 `Illegal`, 0 `Unknown`, 0 stuck |
| T5.8 | S | Log-witness check | Agrees with Porcupine on every seed |
| T5.9 | S | INV-9 | Never violated |
| T5.10 | S | Scripted retries: (a) leader dies after commit, before reply; (b) leader dies before replicating; (c) same request delivered to two nodes; (d) `PutIfAbsent` retried after it succeeded | (a) and (d) return the original result, (b) applies once, (c) applies once |
| T5.11 | S | `NotLeader` hint is followed, no hint means try the next node | Passes |
| T5.12 | S | Forced deadline expiry | History records `unknown`, session discarded |
| T5.13 | S | Non-vacuity over the 1,000 seeds | Median at least 500 definite operations per run, every operation type at least 3% of completions, conditional writes both succeed and fail at least 20% of the time |
| T5.14 | S | Planted B01, B02, B03, B09, B10 | All caught |

T5.10(d) is the origin-story test: a retried conditional insert must not report failure for its own success.

### M6. Snapshots, log compaction, ReadIndex, CheckQuorum

| ID | Type | Test | Pass when |
|---|---|---|---|
| T6.1 | U | `Restore(Snapshot())` on `MemSM`, including sessions | State hash equal |
| T6.2 | S | INV-11 by shadow replay | Never violated |
| T6.3 | S | 10 virtual minutes of writes | Log length at most threshold + trailing + one batch |
| T6.4 | S | InstallSnapshot with chunk loss, duplication, reordering, and a leader change mid-transfer | Follower ends with the leader's state hash |
| T6.5 | S | Crash at every filesystem operation during snapshot write and during install | Restart gives old state or new state, never a mix |
| T6.6 | S | Restart from snapshot plus log suffix | State equals canonical replay |
| T6.7 | U | ReadIndex: not served before the no-op commits, needs majority acks from the current term, one round serves a batch | Table passes |
| T6.8 | S | Scripted stale leader: isolate the leader, read from it | The read never succeeds. Reads on the new leader see the new writes. |
| T6.9 | S | CheckQuorum | Isolated leader steps down within one election timeout |
| T6.10 | S | Log growth | Equals writes + no-ops + session registrations, reads add nothing |
| T6.11 | S | `snapshot-heavy` coverage | Median run has at least 5 snapshots and 1 InstallSnapshot |
| T6.12 | S | Planted B11, B12 | Both caught |
| T6.13 | S | 2,000 seeds across `mixed`, `crash-heavy`, `partition-heavy`, `snapshot-heavy`, then the 10,000-seed headline profile | 0 `Illegal`, 0 `Unknown`, 0 stuck |

### M7. LSM 1: memtable, WAL, recovery

| ID | Type | Test | Pass when |
|---|---|---|---|
| T7.1 | U, F | Write batch encode and decode | Round trip, 60 s fuzz |
| T7.2 | U | Skip list: ordered iteration, seek, several versions of one key ordered newest first | Property holds on random input |
| T7.3 | M | Engine vs map, 100,000 operations, no crashes | No differences |
| T7.4 | M | Engine vs map with crashes on CrashFS, sync mode, 10,000 sequences | No differences. Every returned `Apply` survives. |
| T7.5 | M | No-sync mode | Recovered state is a prefix of applied batches |
| T7.6 | S | Crash at every filesystem operation during one `Apply` | Whole batch or nothing |
| T7.7 | U | Deleted key: `Get` says not found, iterator skips it | Passes |
| T7.8 | U | Benchmarks | Numbers saved to `results/` |

### M8. LSM 2: SSTables, bloom filters, flush, manifest

| ID | Type | Test | Pass when |
|---|---|---|---|
| T8.1 | U | SSTable round trip: read all, seek each key, keys that exactly fill a block, a value larger than a block | Passes |
| T8.2 | U | Writer rejects keys that are not in order | Error |
| T8.3 | U | Flip every byte of a small table, one at a time | Each read returns the right data or a checksum error, never wrong data |
| T8.4 | U | Bad magic, wrong version, truncated file | Clear error |
| T8.5 | U | Bloom filter, 1,000,000 keys | 0 false negatives, false positive rate at most 1.2% |
| T8.6 | U | Bloom hash golden vector (fixed keys give fixed bit positions, committed in `testdata/`) | Matches, so the hash is stable across restarts and Go versions |
| T8.7 | U | Flush: table contents equal memtable contents. WAL removed only after the manifest edit is fsynced. | Passes |
| T8.8 | S | Crash at every filesystem operation during one flush | Recovery equals the model before or after the flush |
| T8.9 | M | Model test, 4 KB memtable, crashes, 10,000 sequences | No differences |
| T8.10 | U | Manifest replay. Missing or corrupt `CURRENT` gives a clear error. Files not in the manifest are removed on open. | Passes |
| T8.11 | U | Same key overwritten across 5 flushes | Newest value returned |
| T8.12 | S | Planted B14 | Caught |

### M9. LSM 3: compaction, merging iterator, snapshots

| ID | Type | Test | Pass when |
|---|---|---|---|
| T9.1 | M | Merging iterator vs model over random overlapping sources with tombstones and versions | Same sequence |
| T9.2 | M | Compaction on 1,000 random engine states | Visible state hash unchanged |
| T9.3 | U | Level invariant after every compaction | L1 and below never overlap |
| T9.4 | U | Resurrection test: put a key, push it deep, delete it, compact only the top | Key stays deleted |
| T9.5 | M | Snapshot isolation under 10,000 later writes and compactions | Iterator returns the pin-time state exactly |
| T9.6 | U | Releasing a snapshot | Old versions are collected on the next compaction |
| T9.7 | S | Crash at every filesystem operation during one compaction | State equals the model, no leaked files after reopen |
| T9.8 | M | Full model test: overwrites, deletes, snapshots, crashes, 10,000 sequences | No differences |
| T9.9 | U | Delete everything, compact | Disk usage under 1 MB |
| T9.10 | U | Read amplification | A point read opens at most L0 files + levels. Bloom skips are counted. |
| T9.11 | U | Write stall in production mode, with `-race` | Engages at the L0 limit, releases after compaction |
| T9.12 | U | Write amplification metric | Equals bytes written to tables and WAL divided by user bytes, checked on a small hand-computed case |
| T9.13 | S | Planted B13 | Caught |

### M10. LSM as the Raft state machine

| ID | Type | Test | Pass when |
|---|---|---|---|
| T10.1 | M | Same committed log through `MemSM` and `LsmSM`, 1,000 random logs | Identical results and state hash |
| T10.2 | S | Crash at every filesystem operation during one apply batch | Item change, session update and applied index land together or not at all |
| T10.3 | U | Restart reconciliation: engine ahead of log, behind log, equal | Correct in all three |
| T10.4 | S | Snapshot stream while writes continue, then `Restore` | State hash equals the pinned state |
| T10.5 | S | Crash at every filesystem operation during the snapshot-install pointer switch | Old engine or new engine, never neither |
| T10.6 | S | INV-12 under `snapshot-heavy` with 4 KB memtables | Never violated |
| T10.7 | S | Sessions after reopen | Equal to sessions before the crash |
| T10.8 | S | Every planted bug B01 to B15 on the full stack | All caught |
| T10.9 | S | **Full-stack headline: 10,000 seeds** | 0 `Illegal`, 0 `Unknown`, 0 stuck |
| T10.10 | S | Simulator speed on the full stack | Median run at most 250 ms wall time |

### M11. Real cluster

| ID | Type | Test | Pass when |
|---|---|---|---|
| T11.1 | U, F | Wire codec | Round trip, 60 s fuzz |
| T11.2 | E | Transport: reconnects after a peer restart, drops when the queue is full and counts it, rejects oversized frames | Passes |
| T11.3 | E | HTTP contract per endpoint: validation error 400, condition failed 409, not leader 421 with hint, throttled 429, unavailable 503 | Passes |
| T11.4 | U | Client vs a fake server: retry reuses `(session, seq)`, hint followed, backoff within bounds, deadline gives `ErrUnknownOutcome`, session then discarded | Passes |
| T11.5 | U, F | Condition string parser, at least 40 cases including errors. Output equals the hand-built tree. | Table passes, fuzz never panics |
| T11.6 | E | 3 nodes on localhost, 10,000 operations from 8 clients, one leader kill | Porcupine `Ok` |
| T11.7 | E | Shutdown | Goroutine count returns to baseline |
| T11.8 | E | Whole suite with `-race` | No races |
| T11.9 | E | Saturate the proposal queue | `Throttled` returned, memory stays bounded |
| T11.10 | E | Two concurrent conditional debits on one balance | Exactly one succeeds |
| T11.11 | U | CLI output for each command | Matches golden files |
| T11.12 | E | `/status` and `/metrics` | Parse, and report the right leader |

### M12. Process-level chaos

| ID | Type | Test | Pass when |
|---|---|---|---|
| T12.1 | U | Fault proxy: pass, blackhole, delay, reset, per direction | Bytes behave as configured |
| T12.2 | E | Harness self-test with a build that has B01 on | The harness fails the run |
| T12.3 | E | 100 runs, 45 s each (70 with 3 nodes, 30 with 5) | 0 `Illegal`, 0 `Unknown` |
| T12.4 | E | Convergence after quiesce, through `/status` | Same applied index and state hash on all nodes |
| T12.5 | E | Restart storm: kill a node within 100 ms of start, 20 times | It still comes up and catches up |
| T12.6 | E | SIGSTOP the leader for 5 s, then SIGCONT (Unix) | It steps down. No stale read. |
| T12.7 | E | Artifacts from a failing run | Logs, history, visualisation and fault schedule all present |
| T12.8 | E | Planted B01, B03, B09 on real processes | Each caught within 20 runs |

### M13. Benchmarks and optimisations

| ID | Type | Test | Pass when |
|---|---|---|---|
| T13.1 | U | Histogram vs exact percentiles on known distributions | Error at most 1% |
| T13.2 | E | Open-loop generator against a server that stalls for 1 s | Reported p99 includes the queueing delay (about 1 s). The closed-loop number does not, and the test shows both. |
| T13.3 | E | Achieved rate vs target rate | Within 1%, otherwise the run is marked invalid |
| T13.4 | S | After each optimisation A1, A2, A3 | 10,000-seed headline profile and all planted bugs, both green, on the commit that enables it |
| T13.5 | S | A3 only: crash tests with the LSM WAL off | Memtable loss is repaired by log replay. INV-12 holds with the durable index equal to the flushed index. |
| T13.6 | E | 10-second benchmark smoke test in CI | Runs and produces valid JSON |
| T13.7 | U | fsync probe | Reports p50 and p99, flags a suspiciously fast disk (p50 under 50 microseconds) |

### M14. Results, write-up, demo

| ID | Type | Test | Pass when |
|---|---|---|---|
| T14.1 | E | CI job that runs the README commands on a fresh clone | Under 10 minutes, all succeed |
| T14.2 | U | Every results link in the README | Points at an existing file |
| T14.3 | U | `grep -n TBD README.md` | No matches |

## 7. What these tests do not show

Kept here so nobody, including me, reads more into a green run than it supports.

- Random testing finds bugs. It does not prove there are none.
- Tier 1 does not run the shell (sockets, goroutines, timers). Tier 2 does, but with far fewer runs and no control over scheduling.
- Tier 2's SIGKILL does not lose unsynced data. Missing-fsync bugs are covered only by CrashFS.
- CrashFS models a simple disk: append-only files, prefix loss, lost directory entries. Real disks can do stranger things (corrupt fsynced blocks, lie about fsync).
- The checker workload uses one integer attribute and 5 keys. The wider API (strings, booleans, `Set` and `Remove`, nested conditions) is covered by unit and table tests, not by linearizability runs.
- The simulator's client is a second implementation of the client protocol. The real client is covered by T11.4, T11.6 and Tier 2.
