# Planted bugs on the full stack

Code commit: `f90e83a`. Regenerate with `make bugs-results`.

Each bug is switched on alone (build tag `quorum_bugs`) and seeds are run from 1 until the first violation. Only the black-box invariants are on (the T3.14 persist-order check is off), so nothing here is caught by a check written for that bug.

| Bug | What it does | Caught | First seed | First violation |
|---|---|---|---|---|
| B01 | leader answers reads without confirming it still leads | yes | 14 | linearizability: Porcupine found no valid order for the client history |
| B02 | followers answer reads | yes | 4 | linearizability: Porcupine found no valid order for the client history |
| B03 | leader acknowledges a write before it commits | yes | 1 | log witness: credit(k1, 1) at index 46 saw credit(k1, 1) -> ok 1, the log replay gives credit(k1, 1) -> ok 2 |
| B04 | leader commits an earlier-term entry by counting replicas | scripted only | | not caught in 3000 random seeds; `raft.TestFigure8` fails with it on |
| B05 | vote sent before it is persisted | yes | 44 | INV-6: node 1 restarted at term 5 after sending messages in term 6 |
| B06 | follower acknowledges entries before persisting them | yes | 1 | INV-7: node 0 is missing applied entry 644 (term 18) at the end |
| B07 | vote granted without the log up-to-date check | yes | 1 | INV-4: new leader 1 of term 9 is missing committed entry 247 (term 8) |
| B08 | conflicting log suffix not truncated | yes | 82 | INV-3: nodes 0 and 1: both have term 2 at index 471 but differ at index 467 |
| B09 | session deduplication disabled | yes | 1 | INV-9: session 2 seq 9 took effect twice (second time at index 70) |
| B10 | condition evaluated on the leader at propose time | yes | 1 | log witness: cas(k0, 127->129) at index 41 saw cas(k0, 127->129) -> failed, the log replay gives cas(k0, 127->129) -> ok |
| B11 | session table left out of snapshots | yes | 1 | INV-11: node 1 restored a snapshot at 200 whose state differs from replaying the log |
| B12 | ReadIndex served before the leader commits in its term | yes | 937 | linearizability: Porcupine found no valid order for the client history |
| B13 | compaction drops a tombstone above the bottom level | scripted only | | not caught in 2000 random seeds; `lsm.TestNoResurrection` fails with it on |
| B14 | no directory fsync after renaming CURRENT | scripted only | | not caught in 2000 random seeds; `lsm.TestCrashDuringOpen` fails with it on |
| B15 | WAL trusts records with a bad checksum | scripted only | | not caught in 1000 random seeds; `wal.TestBadChecksumInLastRecordIsDropped` fails with it on |

Every node runs the LSM engine (`raftsim.FullStack`: 4 KiB memtables, L0 compaction at 2 tables, 2 KiB L1). "Scripted only" means random seeds did not expose the bug through the whole system within the budget, and the named storage test does (`make bugs`).
