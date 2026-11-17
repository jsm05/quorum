# M6: four profiles, 500 seeds each

Code commit: `619da84`. 3 nodes, 8 clients, reads through ReadIndex, snapshots every 500 entries (snapshot-heavy: every 50, 256-byte chunks, 4 KiB WAL segments). T6.13 asks for 2,000 seeds across the four profiles before the headline run.

## mixed

```
$ quorum-sim --system raft-kv --profile mixed --nodes 3 --seeds 1-500 --out results/m6-mixed-3n.jsonl
system raft-kv, profile mixed, 3 nodes, 500 runs in 36.552s (583050 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
operations: 794775 checked (794756 definite, 19 unknown outcome)
faults injected: F1:1181 F2:1234 F3:1238 F4:1291 F5:1165 F6:1169 F7:1273 F8:1214 F9:1307 F10:1270 F11:1262 F12:1209
```

## crash-heavy

```
$ quorum-sim --system raft-kv --profile crash-heavy --nodes 3 --seeds 1-500 --out results/m6-crash-heavy-3n.jsonl
system raft-kv, profile crash-heavy, 3 nodes, 500 runs in 43.211s (367657 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
operations: 544083 checked (543544 definite, 539 unknown outcome)
faults injected: F1:8015 F2:7772 F3:7924
```

## partition-heavy

```
$ quorum-sim --system raft-kv --profile partition-heavy --nodes 3 --seeds 1-500 --out results/m6-partition-heavy-3n.jsonl
system raft-kv, profile partition-heavy, 3 nodes, 500 runs in 37.028s (621849 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
operations: 905915 checked (905914 definite, 1 unknown outcome)
faults injected: F4:2949 F5:2999 F6:2936 F7:2899 F11:2944
```

## snapshot-heavy

```
$ quorum-sim --system raft-kv --profile snapshot-heavy --nodes 3 --seeds 1-500 --out results/m6-snapshot-heavy-3n.jsonl
system raft-kv, profile snapshot-heavy, 3 nodes, 500 runs in 32.278s (643361 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
operations: 793237 checked (793202 definite, 35 unknown outcome)
faults injected: F1:1450 F2:1442 F3:1476 F4:1442 F5:1470 F6:1496 F7:1455 F8:1467 F10:1561 F11:1442
```

Raw results are gzipped next to this file.
