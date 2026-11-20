# Fault suites on the commits that turn each optimisation on

One row per commit, from `summary.txt`. Each suite is the 10,000-seed full-stack
headline (`quorum-sim --system raft-kv --profile headline --engine lsm`), the 15
planted bugs on the full stack (`TestPlantedBugs`, `QUORUM_ENGINE=lsm`) and the
storage planted bugs (`scripts/bugs.sh`).

## A3: one run under the validity floor

On the A3 commit (0e1a7a3) seed 1573 is Ok but finished 439 definite operations,
under the 500 that EVAL 2.5 asks for, so it does not count: 9,999 valid runs, all
Ok. The same seed did 1,101 on the A4 commit and 1,154 on the A2 commit.

Why: A3 changes the timing of disk work, so the nemesis draws a different fault
schedule from the same seed. In this schedule an F1 crash point was armed on node
2 while it was already down, and `CrashFS.Crash` on a crashed disk returns before
disarming, so the point fired during the next restart. That happened three times
(17.2 s, 26.2 s, 43.4 s), node 2 spent most of the run down, and node 0 and node 1
crashed in between, so there was often no quorum. The rest of the distribution is
unchanged: mean definite operations 1,661.0 (A4), 1,660.8 (A2), 1,662.0 (A3), and
the next lowest A3 run has 688.

The crash-point-on-a-down-node behaviour is a useful fault (crash during
recovery) and stays.

## restore-fix: the Restore write-stall fix

`afd17d5` fixes a bug the W3 benchmark found (FAILURE_LOG): `Restore` failed
with a write stall under step compaction. The headline ran on `afd17d5`; the
environment restarted during the planted-bug step, so that step was rerun on
`f90e83a`, which changes only the benchmark and docs (`git diff afd17d5
f90e83a -- internal cmd/quorumd` touches no system code). The headline is
byte-for-byte the same operation count as A6 (16,621,548): the simulator's
snapshots hold 5 keys and never stall, which is also why it missed the bug.

## Planted bugs caught by random seeds, commit by commit

All 15 are caught on every commit (random seeds or the named scripted test).
How many random seeds catch through the whole system changed:

| Commit | Random seeds catch | Scripted only |
|---|---|---|
| M10 (`full-stack-planted-bugs.md`) | 13 | B13, B15 |
| A4, A2 | 13 | B13, B15 |
| A3 (engine WAL off), A5 | 12 | B13, B14, B15 |
| A6 (lazy snapshots), restore-fix | 11 | B04, B13, B14, B15 |

- **B14** (no directory fsync after renaming CURRENT) stops being visible
  through the system once the engine's WAL is off. Losing the CURRENT rename
  takes the engine back to its previous manifest, and the node replays the rest
  from the Raft log, which is now the only WAL. So the bug no longer loses
  acknowledged data in this configuration; it still breaks the engine on its
  own, which `lsm.TestCrashDuringOpen` shows.
- **B04** (Figure 8) was caught at seed 1,644 before A6 and is not caught in the
  3,000-seed budget after it. A6 changes when snapshot work happens, so the
  random schedules change, and the Figure 8 interleaving is rare to begin with.
  `raft.TestFigure8` still fails with it on. This is a real loss of random
  coverage, not a design property.
