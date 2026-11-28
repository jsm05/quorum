# M3: Raft elections under faults

Code commit: `8e19842`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs). Run shape: 60 s of faults (profile `election`: crashes F1 to F3, partitions F4 to F7, pauses F11, clock drift F12), then heal and 15 s quiet. No client load: M3 has no replication yet.

Checked after every event: at most one leader per term (INV-1); no node votes twice in a term, and no term, commit or applied index goes backwards (INV-6); a leader never counts itself beyond its durable log (INV-8). At the end: a stable leader within 5 s of the final heal.

## 3 nodes, seeds 1 to 1,000

```
$ quorum-sim --system raft --profile election --nodes 3 --seeds 1-1000 --out results/m3-elections-3n.jsonl
system raft, profile election, 3 nodes, 1000 runs in 6.721s (3502845 events/s)
verdicts: Ok 1000, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
faults injected: F1:3282 F2:3348 F3:3229 F4:3232 F5:3248 F6:3300 F7:3329 F11:3342 F12:3170
```

## 5 nodes, seeds 1 to 1,000

```
$ quorum-sim --system raft --profile election --nodes 5 --seeds 1-1000 --out results/m3-elections-5n.jsonl
system raft, profile election, 5 nodes, 1000 runs in 15.623s (2828089 events/s)
verdicts: Ok 1000, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
faults injected: F1:3269 F2:3390 F3:3272 F4:3244 F5:3181 F6:3231 F7:3344 F11:3361 F12:3267
```

- 3 nodes: 8,174 leader changes in total (about 8.2 per run), highest term reached 16. Crashes undid 0 directory entries, dropped 1,712 unsynced bytes and tore 23 files.
- 5 nodes: 7,572 leader changes in total (about 7.6 per run), highest term reached 17. Crashes undid 0 directory entries, dropped 1,273 unsynced bytes and tore 10 files.

Zero lost directory entries is expected: the WAL syncs its directory every time it creates a segment, and at 4 MiB segments none of these runs rotated. The disk faults that matter here are the dropped unsynced bytes and torn tails.

Planted bugs caught so far: B05 and B15, see `results/raft-planted-bugs.md` and `make bugs`.
