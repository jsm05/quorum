# M10: full-stack headline, 10,000 seeds

Code commit: `d5f1b26`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs, two processes in parallel). The whole stack below the network shell: Raft with PreVote and CheckQuorum, the WAL on CrashFS, the key-value state machine with sessions **on the LSM engine** (WAL, memtable, SSTables with bloom filters, manifest, leveled compaction), checkpoints that cut the log, InstallSnapshot into a fresh engine directory, and ReadIndex reads. Every node's engine uses tiny sizes so it works hard: 4 KiB memtables, L0 compaction at 2 tables, 2 KiB L1, 2 KiB output tables (`raftsim.FullStack`).

Run shape (EVAL 2.2), the same as the M6 headline: seeds 1 to 10,000. Seed s picks its fault profile by s mod 10 (0-6 `mixed`, 7 `crash-heavy`, 8 `partition-heavy`, 9 `snapshot-heavy` with checkpoints every 50 entries, 256-byte chunks and 4 KiB WAL segments) and its cluster size by (s div 10) mod 5 (0-2: 3 nodes, 3-4: 5 nodes). Each run: 60 s of faults, heal, 15 s quiet; 8 clients on 5 keys.

Checked in every run: Porcupine on the client history, the log witness, INV-1 to INV-12 (INV-3 every 2,000 events and at the end), and a stable leader within 5 s plus full convergence after the final heal. INV-11 now also runs on **every restart**: the engine a node recovers from disk must hash to the state from replaying the canonical log up to the engine's applied index.

```
$ quorum-sim --system raft-kv --profile headline --engine lsm --seeds 1-5000     --out m10a.jsonl
$ quorum-sim --system raft-kv --profile headline --engine lsm --seeds 5001-10000 --out m10b.jsonl
```

## Result

| | |
|---|---|
| Runs | 10,000 (seeds 1 to 10,000, none skipped) |
| Verdicts | Ok 10,000, Illegal 0, Unknown 0, Stuck 0 |
| Healed at the end | 10,000 of 10,000 |
| Cluster sizes | 3 nodes: 6,000, 5 nodes: 4,000 |
| Profiles | mixed 7,000, crash-heavy 1,000, partition-heavy 1,000, snapshot-heavy 1,000 |
| Client operations checked | 16,588,601 (453 unknown outcome, 0.003%) |
| Definite operations per run | median 1,683, minimum 589 |
| Conditional writes | 3,022,604 succeeded, 4,027,948 failed their condition |
| Log entries committed | 11,918,751 |
| Faults injected | 313,567: F1:35,900 F2:36,087 F3:36,045 F4:26,262 F5:26,082 F6:26,393 F7:26,033 F8:20,301 F9:17,069 F10:20,099 F11:26,012 F12:17,284 |
| Leader changes | 92,994 |
| Checkpoints / snapshots installed from a leader / state machine restores (restart or install), each checked by INV-11 | 129,081 / 13,511 / 103,200 |
| LSM work (nodes running at the end, since their last start; a lower bound) | 1,059,232 flushes, 528,455 compactions |
| Wall time per run | median 126 ms, 90th percentile 209 ms, max 402 ms (M6 on the in-memory state machine: median 85 ms) |

**Validity bar (EVAL 2.5): every run had at least 500 definite operations (minimum 589) and at least one fault, so all 10,000 runs are valid.**

**0 violations, 0 inconclusive checks and 0 stuck runs in 10,000 valid seeded runs on the full stack.** That is evidence, not proof (TEST_SPEC section 7). Harness sensitivity on the full stack: `results/full-stack-planted-bugs.md`.

**Speed (T10.10):** the median run takes 126 ms of wall time, under the 250 ms bar, so open question Q2 does not need deciding now.

Raw results: `results/m10-headline.jsonl.gz` (one JSON line per run, sorted by seed).
