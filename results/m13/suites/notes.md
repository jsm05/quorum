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
