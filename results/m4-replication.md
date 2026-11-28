# M4: Raft log replication under faults

Code commit: `cdeff97`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs). Run shape: 60 s of faults, then heal and 15 s quiet. A client proposes a command to whichever node thinks it leads, every 1 to 100 ms, until 7.5 s before the end.

Checked after every event: INV-1 (one leader per term), INV-2 (a leader's log only grows), INV-4 (a new leader holds every entry committed in an earlier term), INV-5 (every node applies the same entry at each index), INV-6 (one vote per term, no term/commit/applied regression), INV-8 (a leader counts itself only for durable entries). Every 2,000 events and at the end: INV-3 (log matching). At the end: INV-7 (every node holds every applied entry) and INV-10 (equal commit, applied and state hash on every node), plus a stable leader within 5 s of the final heal. Raft also asserts on itself that a committed entry is never truncated.

## crash-heavy, 3 nodes, seeds 1 to 500

```
$ quorum-sim --system raft --profile crash-heavy --nodes 3 --propose-every 100ms --seeds 1-500 --out results/m4-replication-crash-heavy-3n.jsonl
system raft, profile crash-heavy, 3 nodes, 500 runs in 11.827s (1176196 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
entries committed: 511402
faults injected: F1:8015 F2:7772 F3:7924
```

## crash-heavy, 5 nodes, seeds 1 to 500

```
$ quorum-sim --system raft --profile crash-heavy --nodes 5 --propose-every 100ms --seeds 1-500 --out results/m4-replication-crash-heavy-5n.jsonl
system raft, profile crash-heavy, 5 nodes, 500 runs in 26.326s (1164128 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
entries committed: 631736
faults injected: F1:8015 F2:7772 F3:7924
```

## partition-heavy, 3 nodes, seeds 1 to 500

```
$ quorum-sim --system raft --profile partition-heavy --nodes 3 --propose-every 100ms --seeds 1-500 --out results/m4-replication-partition-heavy-3n.jsonl
system raft, profile partition-heavy, 3 nodes, 500 runs in 10.014s (1821504 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
entries committed: 585862
faults injected: F4:2948 F5:2996 F6:2916 F7:2892 F11:2959
```

## partition-heavy, 5 nodes, seeds 1 to 500

```
$ quorum-sim --system raft --profile partition-heavy --nodes 5 --propose-every 100ms --seeds 1-500 --out results/m4-replication-partition-heavy-5n.jsonl
system raft, profile partition-heavy, 5 nodes, 500 runs in 21.605s (1595036 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
entries committed: 592668
faults injected: F4:2967 F5:2906 F6:2952 F7:2909 F11:3003
```

**Total: 2,000 runs, 2,000 Ok, 0 violations, 0 stuck. 2,321,668 entries committed (median 1,182 per run, minimum 663). 20,255 leader changes.**

Planted bugs: see `results/raft-planted-bugs.md`. B05, B06, B07 and B08 are caught by random seeds; B04 is caught only by the scripted Figure 8 test (`raft.TestFigure8`), not by 3,000 random seeds.
