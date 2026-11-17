# Progress

Updated at the end of every build session. The next session starts by reading this.

## Milestones

| # | Milestone | Status | Session date | Notes |
|---|---|---|---|---|
| M1 | Oracle first: model, history, checker, broken fakes | done | 2026-11-17 | 5 of 5 broken fakes caught, see `results/m1-broken-fakes.md` |
| M2 | Deterministic simulator, CrashFS, nemesis | done | 2026-11-17 | see `results/m2-toy-stores.md` |
| M3 | WAL and Raft elections | next | | |
| M4 | Raft log replication | not started | | |
| M5 | KV state machine, conditional writes, sessions | not started | | |
| M6 | Snapshots, log compaction, ReadIndex, CheckQuorum | not started | | |
| M7 | LSM 1: memtable, WAL, recovery | not started | | |
| M8 | LSM 2: SSTables, bloom filters, flush, manifest | not started | | |
| M9 | LSM 3: compaction, merging iterator, snapshots | not started | | |
| M10 | LSM as the Raft state machine | not started | | |
| M11 | Real cluster | not started | | |
| M12 | Process-level chaos | not started | | |
| M13 | Benchmarks and three optimisations | not started | | |
| M14 | Results, write-up, demo | not started | | |

## Current state (end of session 1, 2026-11-17)

**What exists**

| Package | What it does |
|---|---|
| `internal/check` | Operation types, history `Recorder`, per-key KV model (`Step`), `Check` (Porcupine), HTML visualisation, the shared `Workload`. Fake stores live in its tests. |
| `internal/vfs` | `FS` / `File` interfaces, `OSFS`, and `CrashFS` (live vs durable views, torn tails, crash points, `Disarm`). |
| `internal/sim` | `World` (virtual clock, event heap, FNV trace hash, seeded streams), `Network`, `Host` (boot, crash, restart, pause, drift), `Client` (toy request protocol), `Nemesis` (F1 to F12, profiles `none`, `net`, `mixed`, `crash-heavy`, `partition-heavy`), `Run`. |
| `internal/sim/toy` | `Single` (correct, one node, dedup by request id) and `PrimaryBackup` (broken). |
| `cmd/quorum-sim` | `--system`, `--profile`, `--nodes`, `--seed`, `--seeds A-B`, `--replay N`, `--out`, `--append`, `--fault-time`, `--quiesce`. |

**Done-when evidence**

| Box | Evidence |
|---|---|
| M1: `make test` with `-race` passes, CI green | Whole suite 14 s with `-race` in the chat workspace; GitHub Actions green |
| M1: correct fake 1,000 of 1,000 Ok, 0 Unknown | `TestCorrectFakeAlwaysPasses`: 1,000 Ok, 4,174 unknown-outcome writes among them |
| M1: 5 broken fakes each flagged within 100 | All flagged on history 1; detection 87 to 100 of 100. `results/m1-broken-fakes.md` |
| M1: golden histories | 17 cases in `TestGoldenHistories`, all match |
| M1: violation page | `out/violation-m1-*.html` from `make m1-results`; screenshot checked in headless Chrome |
| M1: 2,000-op check under 2 s | 1,989 ops in about 30 ms |
| M2: same seed same hash, seeds differ | `TestDeterminism`, `TestSeedsDiffer`, 100 seeds each |
| M2: CrashFS | `TestCrashFSDurability` (10 cases), `TestCrashPoint` (exhaustive over 13 crash points), `TestConformance` on OSFS and CrashFS |
| M2: primary-backup flagged within 50, replay identical | Flagged on seed 1; `make sim-replay SYSTEM=toy-pb PROFILE=mixed SEED=1` twice gives hash `cfb0713d4e13e9ce` both times |
| M2: single node passes 200 seeds | 200 of 200 Ok, 60 s runs, `results/m2-toy-stores.md` |
| M2: at least 200,000 events/s | 6M events/s micro-benchmark, 0.8M to 1.6M events/s in full runs |

**CI:** green on Go 1.24 and stable (run 44023536767). The first push failed staticcheck on an unused test field, fixed in `484a136`.

## Next session: M3 and M4

Start with M3 (WAL and Raft elections), then M4 (log replication) if it fits.

Things M3 will need from what exists:

- `internal/vfs` for the WAL. Use `CrashFS` with `CrashAfter` for the exhaustive WAL crash test (T3.4, T3.6).
- `sim.Process` / `sim.Env` for the Raft node driver. The node must only use `Env` (no wall clock, no goroutines).
- A new `election` profile in `sim.Profiles` (crashes and partitions, no client load). `Config.Clients = 0` already works.
- `sim.LeaderReporter` so F5 isolates the real leader.
- Invariant hooks: the simulator needs a way to inspect every node's Raft state after each event (INV-1, INV-6). Not built yet.
- `internal/bugs` and the `quorum_bugs` build tag do not exist yet.
- `make lint-core` does not exist yet (T3.16).

## Known issues

- Ending any partition fault heals all links, even if another partition fault started meanwhile (documented in `nemesis.go`). Fine for now; revisit if it hides a bug class.
- The client always starts at server 0 and only moves on after a timeout. Raft clients will follow leader hints instead (M5).
