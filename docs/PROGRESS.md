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
| M11 | Real cluster | done | 2026-11-19 | 10,000 ops across a leader kill: Porcupine Ok, see `results/m11-cluster.md` |
| M12 | Process-level chaos | done | 2026-11-19 | 100 of 100 runs Ok, B01/B03/B09 caught by run 2, see `results/m12-chaos.md` |
| M13 | Benchmarks and three optimisations | done | 2026-11-20 | six optimisations, each with a green 10,000-seed and 15-bug suite; peak 729 to 1,944 writes/s, p99 2,040 to 46 ms at 365/s (workspace); see `results/m13/` |
| M14 | Results, write-up, demo | done | 2026-11-20 | v1.0.0; Tier 2 100 of 100 Ok (4,302,581 operations, 894 faults), see `results/m14-chaos.md` |
| M15 | Snapshot streaming (fixes the M13 cascade) | done | 2026-11-27 | 10,000/10,000 Ok and 15/15 on `2866091`; snapshot of 100 MB 66 s to 4.0 s, 1.1 GB in 39 s; W3 completes at the full preload; see `results/m15/README.md` |
| M16 | Batching on the loop and overload | done | 2026-11-28 | 4-vCPU peak 1,809 to 4,445 writes/s; slow-disk collapse fixed; 100/100 real-process runs Ok; see `results/m16/README.md` |

## Current state (session 8, 2026-11-28: M16)

The 4-vCPU reference run (GitHub-hosted runner, `bench` workflow) showed the same peak as 2 vCPU and a p99 of seconds; a laptop with a slow disk collapsed at 512 sessions. M16 measured the cause first (0.99 follower fsyncs per entry), batched everything queued on the server loop, and stopped proposing stale requests. Reference rerun: peak 1,809 to 4,445 writes/s at 3 nodes, 1,388 to 3,179 at 5. Real-process campaign 100 of 100 Ok. Open: the p99 tail on the runner (0.2 to 1.9 s at half load, varying run to run), and the longest follower loop turn after batching (about 800 ms once).

## Session 7 (2026-11-27: M15)

M15 fixed the snapshot cascade: windowed, named transfers streamed from a pinned engine iterator into a new engine on the follower, a transfer that keeps its snapshot, and a log floor. The reproduction test failed on v1.0.0 and passes now. The first fault suite on the fix failed on two seeds; the three bugs behind them were fixed with tests and the suite rerun from the start. Real-process campaign on the M15 code: 100 of 100 Ok, 3,490,937 operations, 890 faults. Code tagged `v1.1.0` (the owner pushes the tag).

Open after M15: the open-loop p99 tail (and a 7 s stall in one W3 run), bytes per committed entry varying 3x between identical runs, and full snapshots under heavy write bursts at 1 GB. See README Limitations.

## Session 6 (2026-11-20: M13 and M14)

All 14 milestones are done and the code is tagged `v1.0.0`. This session:

| Area | What changed |
|---|---|
| `internal/bench`, `cmd/quorum-bench` | Closed and open-loop generators (open loop measures from the scheduled arrival), log-linear histogram, W1 to W3, rig capture and fsync probe, suites with leader and follower time breakdowns, engine amplification, bytes per committed entry, LSM and recovery benchmarks. |
| `internal/chaos` | Failover benchmark (200 kills), phases from node logs. |
| `internal/node`, `internal/raft`, `internal/lsm`, `internal/kv` | A2 send before fsync, A3 engine WAL off, A4 lazy commit, A5 step compaction, A6 lazy snapshots, all on by default; Restore finishes compaction on a write stall. |
| `internal/server` | `/status` hashes only on request, `/debug/engine`, more histograms, bytes-sent counter. |
| `internal/raftsim` | Full stack runs with every optimisation; INV-5/INV-11 wait for a missing index. |
| Docs | README results-first, DESIGN section 14 (differences) and recomputed cost model, EVAL tables and predictions filled, RISKS M14 review, `docs/DEFEND.md`, `make demo`, `make bench-reference`. |

**Done-when evidence (M13)**

| Box | Evidence |
|---|---|
| Every table in EVAL 5, 6 and 7 filled, raw output committed | EVAL 5.5, 5.6, 6, 7 filled with workspace numbers; `results/m13/`. Two cells are partial and say why: 1 GB recovery and snapshot transfer (state capped by the snapshot cascade), bloom benefit measured in the engine benchmark because W3 did not complete |
| Each optimisation: before and after numbers, green 10,000 seeds and 15 of 15 on its commit | `results/m13/ablations.md`; `results/m13/suites/summary.txt` (A4 `9ed4f12`, A2 `afb037c`, A3 `0e1a7a3`, A5 `fa640cb`, A6 `db5d90f`, Restore fix `afd17d5`) |
| Predictions table filled, including misses | EVAL 8 |
| Leader CPU profile at peak, top five noted | `results/m13/leader-3D.pprof`, `results/m13/performance.md` |
| Open-loop generator shown to report queueing delay | `TestOpenLoopSeesStall`: open p99 971 ms vs closed 1.3 ms against a stalled server |

**Done-when evidence (M14)**

| Box | Evidence |
|---|---|
| Fresh clone: unit tests, 200-seed simulation, one planted bug and the 3-node demo in under 10 minutes | Fresh local clone in the workspace (2 vCPUs): `make test-short` 371 s, `make headline-sim SEEDS=1-200` 30 s (200 Ok), `make bug BUG=B01` 4 s (caught at seed 14), `make demo` 17 s; about 7 minutes in all. The first demo run exposed a script bug (`quorumctl status` exits 1 while a node is down), fixed |
| Every README number links to a file in `results/` at the tag | README tables link `results/m13/…` and `results/m14-chaos.md` |
| No "TBD" in the README | `grep -c TBD README.md` gives 0 |
| Demo 90 s or less | `make demo` script; the recording is the owner's (DECISIONS) |
| Limitations reviewed against RISKS.md | RISKS "M14 review" |

Real bugs found this session: the Restore write stall under step compaction (fixed) and the snapshot cascade past a few hundred MB (open, in Limitations). Both were found by benchmarks, not the fault suite. Harness issues fixed: the status hash stall, the INV-11 false positive, the failover wait, the wiped-follower benchmark.

## After v1.0.0

- Reference-rig numbers: run `make bench-reference` on a dedicated machine (open question Q1).
- Record the demo from `make demo`.
- Find the open-loop tail at 50% load (check message drops under backpressure first).
- Stretch goals in MILESTONES.

## Known issues

- One headline run (seed 4562) fell under the 500-operation validity bar (487) and counts as invalid.
- `make test` with `-race` takes about 100 s on 2 vCPUs, above the 90 s budget; seed counts under `-race` were cut to a thirtieth. On 2026-11-18 `go test -race -short ./...` took 168 s in the chat workspace, 160 s of it in `raftsim` (unchanged code; the workspace seems slower). Watch the CI time.
- Flush runs inline inside `Apply`, so a write that fills the memtable pays for the whole flush (compaction is stepped since A5). There is no immutable memtable yet (DESIGN 8.4 lists one).
- Every table read decodes its whole 4 KiB block (about 19 µs for a key in the oldest of 10 tables). No block cache.
- B04, B13, B14 and B15 are not caught by random full-stack seeds on the shipped config (B04 since A6, B14 since A3; `results/m13/suites/notes.md`). For B13 and B15 (reasons in `results/full-stack-planted-bugs.md`): a delete-heavy simulator workload might expose B13; B15 needs a disk-corruption fault the catalog does not have.
- `Restore` leaves empty engine directories behind (vfs cannot remove a directory). Harmless, and reused.
- The production shell holds its lock for a whole compaction, so writes wait while one runs.
- Chaos runs share one machine and one disk; SIGKILL keeps the page cache, so missing-fsync bugs stay a simulator-only check.
- `quorum-chaos` must run from the repository root (it builds quorumd with `go build`).
- Writes at the client deadline are always reported as unknown outcomes, even when no attempt ever reached a server.
- `Pdeathsig` (orphan protection) is Linux-only.
- Every LSM open writes a new manifest and flushes the recovered WAL into a table, so frequent restarts create small L0 tables (compaction cleans them up).
- T6.8 (scripted stale-leader read) has no dedicated test. Stale reads are covered by Porcupine on every run and by B01/B12 being caught.
- INV-4 only checks entries first applied while the cluster's highest term was below the new leader's term (cannot fire wrongly, may miss some cases). INV-3 runs every 2,000 events.
- Ending any partition fault heals all links (`nemesis.go`).
- The open-loop p99 at 50% load (387 ms at 3 nodes, workspace) is commit wait not explained by any node's fsync or loop turn; not isolated.
- One W3 open-loop run had a 7 s stall (cause not found; the logs were not kept).
- Bytes per committed entry varied from 1.4 to 4.5 KB between identical runs, for the M13 and M15 binaries alike.
- One A3-suite run (seed 1573) fell under the 500-operation bar (439); explained in `results/m13/suites/notes.md`.
