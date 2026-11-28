# Known issues

Smaller issues that are not in the README's Limitations section. Real bugs the harness found, and their fixes, are in [FAILURE_LOG.md](FAILURE_LOG.md).

## Testing

- One headline run (seed 4562) fell under the 500-operation validity bar (487) and counts as invalid. One A3-suite run (seed 1573) fell under it too (439); explained in `results/m13/suites/notes.md`.
- `make test` with `-race` takes about 100 s on 2 vCPUs, above the 90 s budget. Seed counts under `-race` are cut to a thirtieth.
- B04, B13, B14 and B15 are not caught by random full-stack seeds on the shipped config (B04 since A6, B14 since A3; `results/m13/suites/notes.md`). B04 and B14 are caught by scripted tests. A delete-heavy simulator workload might expose B13; B15 needs a disk-corruption fault the catalog does not have (`results/full-stack-planted-bugs.md`).
- T6.8 (scripted stale-leader read) has no dedicated test. Stale reads are covered by Porcupine on every run and by B01 and B12 being caught.
- INV-4 only checks entries first applied while the cluster's highest term was below the new leader's term (it cannot fire wrongly, but may miss some cases). INV-3 runs every 2,000 events.
- Ending any partition fault heals all links (`internal/sim/nemesis.go`).
- Chaos runs share one machine and one disk. SIGKILL keeps the page cache, so missing-fsync bugs stay a simulator-only check.
- `quorum-chaos` must run from the repository root (it builds quorumd with `go build`).
- `Pdeathsig` (orphan protection for chaos child processes) is Linux-only.

## Storage engine

- Flush runs inline inside `Apply`, so a write that fills the memtable pays for the whole flush. There is no immutable memtable yet (DESIGN 8.4 lists one).
- Every table read decodes its whole 4 KiB block (about 19 µs for a key in the oldest of 10 tables). No block cache.
- `Restore` leaves empty engine directories behind (vfs cannot remove a directory). Harmless, and reused.
- The production shell (`internal/lsmrun`) holds its lock for a whole compaction, so writes wait while one runs.
- Every LSM open writes a new manifest and flushes the recovered WAL into a table, so frequent restarts create small L0 tables (compaction cleans them up).

## Client and server

- Writes at the client deadline are always reported as unknown outcomes, even when no attempt ever reached a server.
- One W3 open-loop run at M13 had a 7 s stall (cause not found; the logs were not kept).
- Bytes per committed entry varied from 1.4 to 4.5 KB between identical runs, for the M13 and M15 binaries alike.
