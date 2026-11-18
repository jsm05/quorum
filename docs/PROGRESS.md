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
| M13 | Benchmarks and three optimisations | next | | |
| M14 | Results, write-up, demo | not started | | |

## Current state (end of session 5, 2026-11-19: M11 and M12)

Sessions 1 to 4 built M1 to M10 (see the results files). This session:

| Package | What it does |
|---|---|
| `internal/server` | Shell: one event-loop goroutine owns the node; ticks and timers posted with a blocking send, peer messages with a non-blocking one; bounded proposal queue (4,096, full gives 429); group commit through `node.Batch`; HTTP/JSON API; `/status`, `/metrics` (Prometheus text, by hand); graceful `Close` and abrupt `Kill`. Wire codec (hand-written binary, fuzzed) and TCP transport (bounded per-peer queues that drop, reconnect with backoff, frame size limit). Request-path planted bugs B01, B02, B03, B10. |
| `internal/api` | HTTP types (DynamoDB-style typed values, condition tree) and conversion to `kv`. |
| `client/` | Sessions, retries with full jitter, leader hints, deadline gives `ErrUnknownOutcome` and discards the session, `ParseCondition`, `Options.Spread`. |
| `cmd/quorumd`, `cmd/quorumctl` | Node binary; CLI with `status`, `put`, `get`, `update`, `delete`, `--if`. `make cluster`. |
| `internal/harness` | Runs checker operations through the client (shared by the end-to-end test and chaos). |
| `internal/chaos`, `cmd/quorum-chaos` | Real processes, one-way TCP fault proxy per peer link, nemesis (SIGKILL, SIGSTOP, isolate, minority partition, one-way loss, delay, reset), convergence check, Porcupine, artifact directories. Nightly CI workflow. |

**Done-when evidence**

| Box | Evidence |
|---|---|
| M11: `make cluster` demo, two concurrent debits, one succeeds | Transcript in `results/m11-cluster.md`; `TestConcurrentDebits` (10 rounds) |
| M11: 10,000 ops, 8 clients, one leader kill, Porcupine Ok | `TestEndToEndLeaderKill`: Ok, 0 unknown |
| M11: client tests against a fake server | `client_test.go` |
| M11: `go test -race ./...` green, no goroutine leaks | Race suite green; `TestShutdownLeaksNothing` |
| M11: wire codec fuzzed 60 s | 2,559,515 inputs |
| M12: 100 runs, 70/30, 45 s: 0 violations, 0 unknown | 100 of 100 Ok, 2,516,306 operations, 891 faults (`results/m12-chaos.md`) |
| M12: B01, B03, B09 within 20 runs | Runs 2, 1 and 1 |
| M12: proxy tested on its own | `TestLinkModes`, `TestLinksAreDirectional` |
| M12: failing run leaves everything in one directory | `TestFailedRunKeepsArtifacts`; the bug-hunt runs |
| M12: runs on Linux in CI | `.github/workflows/nightly.yml` |

The harness found no Quorum bugs in M11 or M12. It found one harness bug (a port collision between campaigns; FAILURE_LOG), and the campaign was rerun from the start.

## Next session: M13 and M14

M13: benchmarks on the reference rig (open question Q1), throughput and p99 at 3 and 5 nodes, failover time, the fsync probe, and three measured optimisations, each followed by the full fault suite. Candidates already noted: dropping the LSM's per-entry Raft-side work (A3), block cache or in-block search, letting writes run during compaction in the shell, chunked snapshot streaming. M14: results, README, demo recording, cost model with verified prices.

## Known issues

- One headline run (seed 4562) fell under the 500-operation validity bar (487) and counts as invalid.
- `make test` with `-race` takes about 100 s on 2 vCPUs, above the 90 s budget; seed counts under `-race` were cut to a thirtieth. On 2026-11-18 `go test -race -short ./...` took 168 s in the chat workspace, 160 s of it in `raftsim` (unchanged code; the workspace seems slower). Watch the CI time.
- Flush runs inline inside `Apply`, so a write that fills the memtable pays for the whole flush. There is no immutable memtable yet (DESIGN 8.4 lists one).
- Every table read decodes its whole 4 KiB block (about 19 µs for a key in the oldest of 10 tables). No block cache.
- B13 and B15 are not caught by random full-stack seeds (reasons in `results/full-stack-planted-bugs.md`): a delete-heavy simulator workload might expose B13; B15 needs a disk-corruption fault the catalog does not have.
- The LSM state machine builds InstallSnapshot data in memory from a pinned iterator, like M6 did. Fine at simulator sizes; a chunked stream straight from the iterator is the M11/M13 fix for large states.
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
