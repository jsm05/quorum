# Planted bugs on the full stack

Code commit: `dcfe7a5`. Regenerate with `make bugs-results`.

Each bug is switched on alone (build tag `quorum_bugs`) and seeds are run from 1 until the first violation. Only the black-box invariants are on (the T3.14 persist-order check is off), so nothing here is caught by a check written for that bug.

| Bug | What it does | Caught | First seed | First violation |
|---|---|---|---|---|
| B01 | leader answers reads without confirming it still leads | yes | 14 | linearizability: Porcupine found no valid order for the client history |
| B02 | followers answer reads | yes | 4 | linearizability: Porcupine found no valid order for the client history |
| B03 | leader acknowledges a write before it commits | yes | 1 | log witness: credit(k1, 1) at index 46 saw credit(k1, 1) -> ok 1, the log replay gives credit(k1, 1) -> ok 2 |
| B04 | leader commits an earlier-term entry by counting replicas | yes | 1644 | INV-7: node 2 is missing applied entry 1001 (term 9) at the end |
| B05 | vote sent before it is persisted | yes | 44 | INV-6: node 1 restarted at term 5 after sending messages in term 6 |
| B06 | follower acknowledges entries before persisting them | yes | 3 | INV-7: node 3 is missing applied entry 955 (term 13) at the end |
| B07 | vote granted without the log up-to-date check | yes | 1 | INV-4: new leader 1 of term 9 is missing committed entry 243 (term 8) |
| B08 | conflicting log suffix not truncated | yes | 82 | INV-3: nodes 0 and 1: both have term 2 at index 471 but differ at index 467 |
| B09 | session deduplication disabled | yes | 1 | INV-9: session 2 seq 9 took effect twice (second time at index 70) |
| B10 | condition evaluated on the leader at propose time | yes | 1 | log witness: cas(k0, 127->129) at index 41 saw cas(k0, 127->129) -> failed, the log replay gives cas(k0, 127->129) -> ok |
| B11 | session table left out of snapshots | yes | 1 | INV-11: node 1 restored a snapshot at 200 whose state differs from replaying the log |
| B12 | ReadIndex served before the leader commits in its term | yes | 760 | linearizability: Porcupine found no valid order for the client history |
| B13 | compaction drops a tombstone above the bottom level | scripted only | | not caught in 2000 random seeds; `lsm.TestNoResurrection` fails with it on |
| B14 | no directory fsync after renaming CURRENT | yes | 4 | INV-11: node 2 restored a snapshot at 332 whose state differs from replaying the log |
| B15 | WAL trusts records with a bad checksum | scripted only | | not caught in 1000 random seeds; `wal.TestBadChecksumInLastRecordIsDropped` fails with it on |

Every node runs the LSM engine (`raftsim.FullStack`: 4 KiB memtables, L0 compaction at 2 tables, 2 KiB L1). "Scripted only" means random seeds did not expose the bug through the whole system within the budget, and the named storage test does (`make bugs`).

Why two storage bugs are scripted only on the full stack:

- **B13** needs a key to be deleted, its tombstone compacted into a level above an older copy of the key, and then the key read before anything writes it again. With 5 hot keys, a deleted key is usually rewritten within a few operations, so the newer put hides the resurrected value before any client can see it. The LSM's own random model test catches B13 at seed 1 (`results/storage-planted-bugs.md`). A delete-heavy workload or more keys in the simulator would probably expose it through the whole system; not tried yet.
- **B15** only matters when a WAL record's bytes are damaged while its length stays intact. The nemesis tears writes (a valid prefix survives) but never flips bits, so a torn record fails the length check before the checksum is ever needed. There is no disk-corruption fault in the catalog; the WAL tests flip bytes directly.

B14 shows up through the whole system: a crash between the engine's WAL deletion and the next directory fsync brings back the old `CURRENT`, the node's engine comes back missing a table, and INV-11 sees the restored state differ from the log at seed 4.
