# Failure log

Every real bug the harness found in my own code. Planted bugs do not go here, only real ones. This becomes the README section "Bugs the harness caught in my own code".

| Date | Milestone | Seed / test | Symptom | Root cause | Fix commit |
|---|---|---|---|---|---|
| 2026-11-17 | M3 | `TestPreVoteIsolatedNodeDoesNotDisrupt` (unit test) | An isolated node's term went from 1 to 7 even with PreVote on | When a pre-candidate's own timeout fired again, `campaign` saw it was already a pre-candidate and started a real election, bumping the term. PreVote was only protecting the first timeout. Fix: with PreVote on, every timeout starts a fresh pre-vote; only winning one leads to a real election. | the M3 Raft election commit |
