# Raft planted bugs

Code commit: `8e19842`. Regenerate with `make bugs-results`.

Each bug is switched on alone (build tag `quorum_bugs`) and seeds are run from 1 until the first violation. Only the black-box invariants are on (the T3.14 persist-order check is off), so nothing here is caught by a check written for that bug.

| Bug | What it does | Caught | First seed | First violation |
|---|---|---|---|---|
| B05 | vote sent before it is persisted | yes | 43 | INV-6: node 0 restarted at term 7 after sending messages in term 8 |
