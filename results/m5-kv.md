# M5: linearizable conditional writes on Raft

Code commit: `9bb1fdf`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs). Run shape: 60 s of faults (profile `mixed`, all of F1 to F12), then heal and 15 s quiet. 8 clients, 5 keys (one hot), workload from TEST_SPEC section 4. In-memory state machine, reads through the log, no snapshots yet.

Each run is checked three ways: Porcupine on the client history (per key), a log witness that replays the committed log through the checker's model (outputs must match, acknowledged writes must be in the log in real-time order), and INV-9 (a write's session and seq take effect at most once). All the Raft invariants from M3 and M4 stay on.

## 3 nodes, seeds 1 to 500

```
$ quorum-sim --system raft-kv --profile mixed --nodes 3 --seeds 1-500 --out results/m5-kv-mixed-3n.jsonl
system raft-kv, profile mixed, 3 nodes, 500 runs in 46.875s (478793 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
operations: 812398 checked (812385 definite, 13 unknown outcome)
faults injected: F1:1184 F2:1234 F3:1249 F4:1292 F5:1160 F6:1176 F7:1269 F8:1213 F9:1298 F10:1275 F11:1260 F12:1208
```

## 5 nodes, seeds 1 to 500

```
$ quorum-sim --system raft-kv --profile mixed --nodes 5 --seeds 1-500 --out results/m5-kv-mixed-5n.jsonl
system raft-kv, profile mixed, 5 nodes, 500 runs in 1m16.407s (555395 events/s)
verdicts: Ok 500, Illegal 0, Unknown 0, Stuck 0; not healed at end: 0
operations: 896158 checked (896158 definite, 0 unknown outcome)
faults injected: F1:1241 F2:1275 F3:1222 F4:1287 F5:1190 F6:1210 F7:1245 F8:1189 F9:1231 F10:1213 F11:1298 F12:1223
```

**Total: 1,000 runs, 0 violations, 0 inconclusive, 0 stuck. 1,708,556 client operations checked (13 with unknown outcome), median 1,722 definite per run, minimum 950. 29,642 faults injected, 6,279 leader changes. Conditional writes: 311,603 succeeded, 414,288 failed their condition.**

Only 13 of 1,708,556 operations ended unknown: retries reuse the same session and seq, so a timeout almost always ends in a definite answer instead of an ambiguous one. That is the product claim from DESIGN section 2, measured.

Planted bugs: B01 and B02 (reads served locally) caught by Porcupine, B03 (ack before commit) and B10 (condition checked at propose time) by the log witness, B09 (no deduplication) by INV-9. See `results/raft-planted-bugs.md`.
