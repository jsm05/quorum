# Progress

Updated at the end of every build session. The next session starts by reading this.

## Milestones

| # | Milestone | Status | Session date | Notes |
|---|---|---|---|---|
| M1 | Oracle first: model, history, checker, broken fakes | done | 2026-11-17 | 5 of 5 broken fakes caught, see `results/m1-broken-fakes.md` |
| M2 | Deterministic simulator, CrashFS, nemesis | done | 2026-11-17 | see `results/m2-toy-stores.md` |
| M3 | WAL and Raft elections | done | 2026-11-17 | see `results/m3-elections.md` |
| M4 | Raft log replication | done | 2026-11-17 | see `results/m4-replication.md` |
| M5 | KV state machine, conditional writes, sessions | next | | |
| M6 | Snapshots, log compaction, ReadIndex, CheckQuorum | not started | | |
| M7 | LSM 1: memtable, WAL, recovery | not started | | |
| M8 | LSM 2: SSTables, bloom filters, flush, manifest | not started | | |
| M9 | LSM 3: compaction, merging iterator, snapshots | not started | | |
| M10 | LSM as the Raft state machine | not started | | |
| M11 | Real cluster | not started | | |
| M12 | Process-level chaos | not started | | |
| M13 | Benchmarks and three optimisations | not started | | |
| M14 | Results, write-up, demo | not started | | |

## Current state (end of session 2, 2026-11-17)

**What exists, added this session**

| Package | What it does |
|---|---|
| `internal/bugs` | Planted-bug switches. `bugs.On(id)` is a constant false unless built with `-tags quorum_bugs`; then `QUORUM_BUGS=B05,...` turns bugs on. |
| `internal/wal` | Segmented log, CRC32C per record, torn-tail rule, `ErrCorrupt` for older segments, rotation syncs first, `RemoveBefore`. B15 switch. |
| `internal/raft` | Pure Raft: PreVote, lease check on vote requests (thesis 4.2.3), randomized timeouts, AppendEntries with probe/replicate progress and conflict-term hints, current-term commit rule, no-op on election, per-follower commit propagation, `Ready`/`Advance`. B04, B07, B08 switches. |
| `internal/node` | Driver: rebuilds Raft from the WAL (later entry record replaces that index and everything after), writes entries then hard state, fsyncs, then sends. `DiskLatency` makes durability a later event. The "state machine" is a running hash of applied entries until M5. B05, B06 switches. |
| `internal/raftsim` | Runs real nodes in the simulator. Invariants INV-1 to INV-8 and INV-10 (see TEST_SPEC section 2), liveness after the final heal, optional T3.14 persist-order check, load generator, scripts for tests, planted-bug test (tag `quorum_bugs`). |
| `cmd/lint-core` | Fails if core packages use goroutines, `sync`/`os`/`net`, the wall clock or the global random source. In `make check` and CI. |
| `cmd/quorum-sim` | New system `raft`, flag `--propose-every`. |
| `scripts/bugs.sh` | `make bugs`. |

**Done-when evidence**

| Box | Evidence |
|---|---|
| M3: 1,000 election seeds, 0 INV-1/INV-6 violations | 1,000 at 3 nodes and 1,000 at 5 nodes, all Ok (`results/m3-elections.md`) |
| M3: leader within 5 s of the final heal | Liveness check in every run; 0 Stuck |
| M3: isolated 30 s, rejoins without changing leader or term | `TestIsolatedFollowerRejoinsQuietly`, 20 seeds |
| M3: B05 and B15 caught | B05 at seed 38 (INV-6), B15 fails 3 WAL tests (`make bugs`) |
| M3: WAL fuzz 60 s, 5,000 crash sequences | 3M fuzz runs, no crash; `TestCrashModel` 5,000 sequences |
| M4: 2,000 crash/partition seeds, 0 violations | 2,000 Ok, 2,321,668 entries committed (`results/m4-replication.md`) |
| M4: identical committed logs after quiesce | INV-7 and INV-10 at the end of every run, INV-3 every 2,000 events |
| M4: B04, B06, B07, B08 caught | B06 seed 1, B07 seed 1, B08 seed 2; B04 scripted only (`raft.TestFigure8`), not in 3,000 random seeds (`results/raft-planted-bugs.md`) |
| M4: 10,000 behind with 5 conflicting terms, under 30 round trips | 10,001 entries in 10 round trips (`TestFarBehindFollowerCatchesUp`) |
| M4: no committed entry ever truncated | Assertion in `appendEntries`; never fired in any run |

**CI:** run after the final push (see the last commit).

## Next session: M5 and M6

Start with M5 (KV state machine, conditional writes, sessions), then M6 (snapshots, ReadIndex, CheckQuorum).

Things M5 will need from what exists:

- `node.Node.apply` is a hash today. M5 replaces it with the `StateMachine` interface from DESIGN 8.3 (`MemSM`).
- `node.Node.Propose` returns only an error. M5 needs proposal waiters keyed by (index, term) so a client gets the result of its own command, and `NotLeader` with a hint.
- The KV client protocol goes over the simulated network. `internal/sim` has the toy client; M5 needs the session client from DESIGN 8.6, recording into `check.Recorder`, and `internal/sim.Run` must be able to run the Raft-backed store (or `raftsim` must grow clients and Porcupine). Decide which at the start of M5.
- Reads go through the log in M5 (ReadIndex is M6).
- Planted bugs B01, B02, B03, B09, B10 need switches.

## Known issues

- Ending any partition fault heals all links, even if another partition fault started meanwhile (`nemesis.go`).
- INV-4 only checks entries first applied while the cluster's highest term was below the new leader's term, so it can never fire wrongly; it may miss a violation involving entries committed in the same term window.
- INV-3 runs every 2,000 events and at the end, not after every event (cost).
- B04 is not found by random schedules in 3,000 seeds. Figure 8 needs a very specific interleaving.
- Raw results are committed as JSON lines (about 2.3 MB so far). If the repo grows too much, compress older ones.
