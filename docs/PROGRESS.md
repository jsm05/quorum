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
| M7 | LSM 1: memtable, WAL, recovery | done | 2026-11-18 | see `results/m7-bench.md` |
| M8 | LSM 2: SSTables, bloom filters, flush, manifest | done | 2026-11-18 | bloom 0.825% FP, see `results/m8-lsm.md` |
| M9 | LSM 3: compaction, merging iterator, snapshots | done | 2026-11-18 | write amp 8.73, see `results/m9-lsm.md` |
| M10 | LSM as the Raft state machine | done | 2026-11-18 | full-stack headline 10,000/10,000 Ok, see `results/m10-headline.md`; 13 of 15 planted bugs caught by full-stack seeds |
| M11 | Real cluster | next | | |
| M12 | Process-level chaos | not started | | |
| M13 | Benchmarks and three optimisations | not started | | |
| M14 | Results, write-up, demo | not started | | |

## Current state (end of session 4, 2026-11-18: M7 to M10)

**Added this session**

| Package | What it does |
|---|---|
| `internal/lsm` | Batches (one WAL record each, so atomic across crashes) with a strict decoder; seeded skip-list memtable ordered by (user key asc, seq desc); `DB` with `Open`, `Apply`, `Get`, `NewIterator`, `Flush`, `Close`. SSTables: 4 KiB data blocks, bloom filter block, index block, 40-byte footer with version and magic, CRC32C on every block. Bloom: FNV-1a 64 double hashing, 10 bits/key, 7 probes. Flush to L0 (rotate WAL, write and fsync table and dir, fsync manifest edit, then delete WAL segments). Manifest of version edits in WAL framing; `CURRENT` via temp, fsync, rename, dir fsync. Open replays manifest and WAL tail, flushes it, writes a fresh manifest, switches CURRENT, removes strays. Merging iterator (linear scan). B14 switch. |
| `internal/wal` | `EncodeRecord`/`DecodeRecord` exported for the manifest; `HeaderSize`. |
| `internal/lsm` (M9) | Seven levels, leveled compaction (L0 whole into L1 at 4 tables; deeper levels one table at a time, round robin), snapshot stripes for version collection, tombstones dropped only when no deeper level holds the key (B13), reference-counted tables, `MaintenanceStep`, `ErrWriteStall` in manual mode, `CompactAll`, level self-check after every compaction, metrics (write and space amplification, bloom skips, tables per read), `DB.Sync`. |
| `internal/lsmrun` (M9) | Production shell: mutex plus a background goroutine running `MaintenanceStep`; `Apply` waits while the engine stalls. Not a core package. |
| `internal/kv` (M10) | Command logic shared as `core` over an item store. `LsmSM`: one engine batch per entry (item, touched sessions, applied index and term), engine without per-batch fsync, `Checkpoint`, sessions cached and rebuilt on open, snapshots from a pinned iterator in MemSM's format, `Restore` into a new engine directory with an `ENGINE` pointer switch. |
| `internal/node` (M10) | `StateMachine` interface; `memEngine` (MemSM plus the snapshot file) and `LsmSM`. Start reconciles the log with the state machine's applied index; the log is cut only behind a checkpoint. |
| `internal/raftsim`, `cmd/quorum-sim` (M10) | `FullStack` (LSM under every node, 4 KiB memtables), `--engine lsm`, LSM counters in results, full-stack planted bugs (`QUORUM_ENGINE=lsm`). |

**Done-when evidence**

| Box | Evidence |
|---|---|
| M7: 10,000 random sequences with crashes, 0 differences | `TestCrashModelSync` 10,000 and `TestCrashModelNoSync` 2,000, all pass |
| M7: sync mode keeps every returned batch; no-sync recovers a prefix | Checked in each crash sequence; `TestCrashDuringApply` (crash at each op of a 50-key batch: all or nothing) |
| M7: iterator in order under random inserts and deletes | `TestEngineMatchesMap` (100k ops), `state()` checks order on every read |
| M7: benchmark baseline in `results/` | `results/m7-bench.md`: 4 µs per batch on CrashFS, 158 µs with a real fsync, Get 0.37 µs |
| M8: 4 KiB memtable model test, 10,000 sequences | 0 differences; 21,881 flushes, 40,000 recoveries |
| M8: crash at every op of one flush | `TestCrashDuringFlush` (and `TestCrashDuringOpen` for the manifest switch) |
| M8: bloom, 1M keys | 0 false negatives, 0.825% false positives |
| M8: any single byte flip gives right data or a checksum error | `TestTableCorruptionIsDetected` |
| M8: B14 caught | Crash point 22 of 23 in `TestCrashDuringOpen`; seed 1 of the crash model (`results/storage-planted-bugs.md`) |

| M9: crash model with snapshots, 10,000 sequences | 0 differences; 100,469 compactions (`results/m9-lsm.md`) |
| M9: crash at every op of a compaction | No differences, no leaked files |
| M9: snapshot under 10,000 writes; no overlap below L1; delete all under 1 MB; read amplification | All pass (2,102 bytes left after deleting 3.5 MB) |
| M9: B13 caught | `TestNoResurrection`, crash model seed 1 |
| M10: differential test, 1,000 logs | Identical results, hashes and snapshot bytes (`results/m10-state-machine.md`) |
| M10: crash test for the snapshot-install pointer switch | `TestCrashDuringRestore` |
| M10: full-stack headline | 10,000 of 10,000 valid and Ok, 16,588,601 operations, 313,567 faults (`results/m10-headline.md`) |
| M10: every planted bug on the full stack | 13 of 15 by random seeds; B13 and B15 only by storage tests (`results/full-stack-planted-bugs.md`). **Not fully met.** |
| M10: median run at most 250 ms | 126 ms |

The harness found no engine bugs in M7 or M8. In M9 a model test caught one real bug before it was committed (an iterator sharing a level slice with compaction; FAILURE_LOG). Two test-code mistakes were fixed on the way (a prefix match in a test log lookup, a wrong byte count for the "exactly fills a block" case).

## Next session: M11 and M12

M11 is the real cluster: an HTTP shell around the node driver (one goroutine per node loop, handlers handing requests to it), the client library with retries and idempotency keys, `/status` and `/metrics`. `internal/lsmrun` is the pattern for wrapping a single-threaded core. M12 is process-level chaos: real processes, `kill -9`, pauses and partitions, checked by Porcupine. The node can run on either engine; M11 should default to the LSM.

## Known issues

- One headline run (seed 4562) fell under the 500-operation validity bar (487) and counts as invalid.
- `make test` with `-race` takes about 100 s on 2 vCPUs, above the 90 s budget; seed counts under `-race` were cut to a thirtieth. On 2026-11-18 `go test -race -short ./...` took 168 s in the chat workspace, 160 s of it in `raftsim` (unchanged code; the workspace seems slower). Watch the CI time.
- Flush runs inline inside `Apply`, so a write that fills the memtable pays for the whole flush. There is no immutable memtable yet (DESIGN 8.4 lists one).
- Every table read decodes its whole 4 KiB block (about 19 µs for a key in the oldest of 10 tables). No block cache.
- B13 and B15 are not caught by random full-stack seeds (reasons in `results/full-stack-planted-bugs.md`): a delete-heavy simulator workload might expose B13; B15 needs a disk-corruption fault the catalog does not have.
- The LSM state machine builds InstallSnapshot data in memory from a pinned iterator, like M6 did. Fine at simulator sizes; a chunked stream straight from the iterator is the M11/M13 fix for large states.
- `Restore` leaves empty engine directories behind (vfs cannot remove a directory). Harmless, and reused.
- The production shell holds its lock for a whole compaction, so writes wait while one runs.
- Every LSM open writes a new manifest and flushes the recovered WAL into a table, so frequent restarts create small L0 tables (compaction cleans them up).
- T6.8 (scripted stale-leader read) has no dedicated test. Stale reads are covered by Porcupine on every run and by B01/B12 being caught.
- INV-4 only checks entries first applied while the cluster's highest term was below the new leader's term (cannot fire wrongly, may miss some cases). INV-3 runs every 2,000 events.
- Ending any partition fault heals all links (`nemesis.go`).
