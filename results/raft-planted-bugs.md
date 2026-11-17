# Raft planted bugs

Code commit: `9bb1fdf`. Regenerate with `make bugs-results`.

Each bug is switched on alone (build tag `quorum_bugs`) and seeds are run from 1 until the first violation. Only the black-box invariants are on (the T3.14 persist-order check is off), so nothing here is caught by a check written for that bug.

| Bug | What it does | Caught | First seed | First violation |
|---|---|---|---|---|
| B01 | leader answers reads without confirming it still leads | yes | 14 | linearizability: Porcupine found no valid order for the client history |
| B02 | followers answer reads | yes | 4 | linearizability: Porcupine found no valid order for the client history |
| B03 | leader acknowledges a write before it commits | yes | 1 | log witness: deleteIfExists(k4) at index 96 saw deleteIfExists(k4) -> failed, the log replay gives deleteIfExists(k4) -> ok |
| B04 | leader commits an earlier-term entry by counting replicas | scripted only | | not caught in 3000 random seeds; `raft.TestFigure8` fails with it on |
| B05 | vote sent before it is persisted | yes | 38 | INV-6: node 1 restarted at term 9 after sending messages in term 10 |
| B06 | follower acknowledges entries before persisting them | yes | 1 | INV-7: node 0 is missing applied entry 761 (term 14) at the end |
| B07 | vote granted without the log up-to-date check | yes | 1 | INV-4: new leader 1 of term 12 is missing committed entry 448 (term 11) |
| B08 | conflicting log suffix not truncated | yes | 2 | INV-3: nodes 1 and 4: both have term 5 at index 949 but differ at index 943 |
| B09 | session deduplication disabled | yes | 1 | INV-9: session 10 seq 9 took effect twice (second time at index 99) |
| B10 | condition evaluated on the leader at propose time | yes | 1 | log witness: deleteIfExists(k3) at index 75 saw deleteIfExists(k3) -> failed, the log replay gives deleteIfExists(k3) -> ok |
