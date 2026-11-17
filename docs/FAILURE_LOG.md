# Failure log

Every real bug the harness found in my own code. Planted bugs do not go here, only real ones. This becomes the README section "Bugs the harness caught in my own code".

| Date | Milestone | Seed / test | Symptom | Root cause | Fix commit |
|---|---|---|---|---|---|
| 2026-11-17 | M3 | `TestPreVoteIsolatedNodeDoesNotDisrupt` (unit test) | An isolated node's term went from 1 to 7 even with PreVote on | When a pre-candidate's own timeout fired again, `campaign` saw it was already a pre-candidate and started a real election, bumping the term. PreVote was only protecting the first timeout. Fix: with PreVote on, every timeout starts a fresh pre-vote; only winning one leads to a real election. | `e118e40` |
| 2026-11-17 | M4 | `TestFigure7` cases a and b, `TestNewLeaderAppendsNoOp`, `TestProposeReplicatesAndApplies` (unit tests) | Followers ended with the same log as the leader but commit index 0, so they never applied anything | When the leader's commit advanced, it told every follower, anchored at that follower's current match. A follower whose ack had not arrived yet got a commit message anchored at index 0, which it cannot use. When its ack did arrive, the commit index did not move again, so nobody resent it. Heartbeats would have repaired this within 50 ms in the simulator, which is why only round-based unit tests saw it. Fix: track per follower the highest commit index it has been told it can use, and resend when it catches up. | `1025262` |
