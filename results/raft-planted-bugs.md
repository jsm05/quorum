# Raft planted bugs

Code commit: `3d5a02b`. Regenerate with `make bugs-results`.

Each bug is switched on alone (build tag `quorum_bugs`) and seeds are run from 1 until the first violation. Only the black-box invariants are on (the T3.14 persist-order check is off), so nothing here is caught by a check written for that bug.

| Bug | What it does | Caught | First seed | First violation |
|---|---|---|---|---|
| B01 | leader answers reads without confirming it still leads | yes | 14 | linearizability: Porcupine found no valid order for the client history |
| B02 | followers answer reads | yes | 4 | linearizability: Porcupine found no valid order for the client history |
| B03 | leader acknowledges a write before it commits | yes | 1 | log witness: credit(k1, 1) at index 46 saw credit(k1, 1) -> ok 1, the log replay gives credit(k1, 1) -> ok 2 |
| B04 | leader commits an earlier-term entry by counting replicas | yes | 1644 | INV-7: node 2 is missing applied entry 1001 (term 9) at the end |
| B05 | vote sent before it is persisted | yes | 16 | INV-6: node 0 restarted at term 10 after sending messages in term 11 |
| B06 | follower acknowledges entries before persisting them | yes | 1 | INV-7: node 0 is missing applied entry 687 (term 20) at the end |
| B07 | vote granted without the log up-to-date check | yes | 1 | INV-4: new leader 0 of term 17 is missing committed entry 495 (term 16) |
| B08 | conflicting log suffix not truncated | yes | 73 | INV-4: new leader 0 of term 15 is missing committed entry 302 (term 14) |
| B09 | session deduplication disabled | yes | 1 | INV-9: session 2 seq 9 took effect twice (second time at index 70) |
| B10 | condition evaluated on the leader at propose time | yes | 1 | log witness: cas(k0, 127->129) at index 41 saw cas(k0, 127->129) -> failed, the log replay gives cas(k0, 127->129) -> ok |
| B11 | session table left out of snapshots | yes | 1 | INV-11: node 2 restored a snapshot at 50 whose state differs from replaying the log |
| B12 | ReadIndex served before the leader commits in its term | yes | 937 | linearizability: Porcupine found no valid order for the client history |
