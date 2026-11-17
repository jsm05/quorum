# Progress

Updated at the end of every build session. The next session starts by reading this.

## Milestones

| # | Milestone | Status | Session date | Notes |
|---|---|---|---|---|
| M1 | Oracle first: model, history, checker, broken fakes | done | 2026-11-17 | 5 of 5 broken fakes caught, see `results/m1-broken-fakes.md` |
| M2 | Deterministic simulator, CrashFS, nemesis | done | 2026-11-17 | see `results/m2-toy-stores.md` |
| M3 | WAL and Raft elections | done | 2026-11-17 | see `results/m3-elections.md` |
| M4 | Raft log replication | done | 2026-11-17 | see `results/m4-replication.md` |
| M5 | KV state machine, conditional writes, sessions | done | 2026-11-17 | see `results/m5-kv.md` |
| M6 | Snapshots, log compaction, ReadIndex, CheckQuorum | done | 2026-11-17 | Tier A headline: `results/m6-headline.md` |
| M7 | LSM 1: memtable, WAL, recovery | next | | |
| M8 | LSM 2: SSTables, bloom filters, flush, manifest | not started | | |
| M9 | LSM 3: compaction, merging iterator, snapshots | not started | | |
| M10 | LSM as the Raft state machine | not started | | |
| M11 | Real cluster | not started | | |
| M12 | Process-level chaos | not started | | |
| M13 | Benchmarks and three optimisations | not started | | |
| M14 | Results, write-up, demo | not started | | |

## Current state (end of session 3, 2026-11-17)

**Added this session**

| Package | What it does |
|---|---|
| `internal/kv` | Items (S, N, BOOL), condition trees evaluated at apply time, update actions, versioned JSON command codec, sessions keyed by registration index with deterministic LRU eviction, `MemSM` with `Snapshot`/`Restore` and a sorted-key state hash. B09, B11 switches; `Preview`/`CondHolds` exist only for B03/B10. |
| `internal/raft` | Log with a snapshot offset, `Compact`, `SetSnapshot`, chunked InstallSnapshot (resent on heartbeats, out-of-order chunks answered with the wanted offset), `ReadIndex` (waits for the term's no-op, then a majority-acked heartbeat round), CheckQuorum. `Propose` returns (index, term). B12 switch. |
| `internal/node` | Applies entries through `MemSM`; proposal waiters by index (term mismatch: `ErrProposalLost`); `Read` via ReadIndex; snapshots every `SnapshotThreshold` entries (file: temp, fsync, rename, dir fsync; then WAL rotated into a segment with hard state and tail, older segments removed); installs leader snapshots the same way; restart restores the snapshot then rebuilds the WAL against it (`ErrLogGap` = INV-12). `WAL.Rotate`. |
| `internal/raftsim` | Session clients (DESIGN 8.6) with backoff, hints and a 10 s deadline; server-side request handling; Porcupine + log witness + INV-9 on every run with clients; INV-11 via a shadow state machine; compaction-aware INV-2/3/4/7; `snapshot-heavy` profile; `HeadlineConfig` (EVAL 2.2); planted bugs B01 to B12. |
| `cmd/quorum-sim` | System `raft-kv`; profiles `snapshot-heavy` and `headline` for it. |

**Done-when evidence**

| Box | Evidence |
|---|---|
| M5: 1,000 mixed seeds, 0 violations/unknown/stuck | 1,000 Ok, 1,708,556 ops checked, 13 unknown (`results/m5-kv.md`) |
| M5: median run at least 500 definite ops | Median 1,721 (M5 run), 1,709 in `TestKVUnderFaults` |
| M5: B01, B02, B03, B09, B10 caught | B01 seed 14 and B02 seed 4 (Porcupine), B03 and B10 seed 1 (log witness), B09 seed 1 (INV-9) |
| M5: condition table at least 60 cases, decoder fuzzed 60 s | 64 cases; 3.3M fuzz inputs, no failure |
| M5: log witness agrees with Porcupine on every seed | Both run on every run with clients; both Ok on all 1,000 M5 seeds and 10,000 headline seeds |
| M6: 2,000 seeds across the four profiles | 4 x 500, all Ok (`results/m6-profiles.md`) |
| M6: B11 and B12 caught | B11 seed 1 (INV-11), B12 seed 937 (Porcupine) and `raft.TestReadIndex` |
| M6: log length bounded | Longest log 552 in 10 virtual minutes, bound 806 (`TestLogStaysBounded`) |
| M6: InstallSnapshot ends with the leader's state | INV-11 on every install and restart; `TestFollowerCatchesUpFromSnapshot` with lost chunks |
| M6: reads create no log entries | 1 write + 60 reads commit 3 entries (`TestReadsDoNotGrowTheLog`) |
| M6: Tier A headline, 10,000 seeds | 9,999 valid runs, 0 violations, 0 inconclusive, 0 stuck; 16,523,419 ops; 313,566 faults (`results/m6-headline.md`) |

All 12 planted bugs that exist so far are caught by random seeds (`results/raft-planted-bugs.md`), B04 now at seed 1,644 (it was "scripted only" at M4).

## Next session: M7 and M8 (the LSM)

M7 to M9 only need `internal/vfs`, `internal/wal` and CrashFS. They do not touch Raft. The LSM must eventually implement the same role `kv.MemSM` plays for the node (DESIGN 8.3 `StateMachine`): apply a batch atomically with the applied index, snapshot as a stream, restore. M10 swaps it in.

## Known issues

- One headline run (seed 4562) fell under the 500-operation validity bar (487) and counts as invalid.
- `make test` with `-race` takes about 100 s on 2 vCPUs, above the 90 s budget; seed counts under `-race` were cut to a thirtieth.
- T6.8 (scripted stale-leader read) has no dedicated test. Stale reads are covered by Porcupine on every run and by B01/B12 being caught.
- INV-4 only checks entries first applied while the cluster's highest term was below the new leader's term (cannot fire wrongly, may miss some cases). INV-3 runs every 2,000 events.
- Ending any partition fault heals all links (`nemesis.go`).
