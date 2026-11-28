# M10: the LSM as the Raft state machine

Code commit: `dcfe7a5`. Go 1.24.7, 2-vCPU build VM.

## Done-when

| Box | Result |
|---|---|
| Differential test, 1,000 random logs: identical results and state hash | Yes: results, hashes and snapshot bytes identical, with clean reopens every 50 entries (`TestLsmSMMatchesMemSM`) |
| Crash-point test for the snapshot-install pointer switch | Every op of `Restore`, torn and untorn: always the old engine or the new one, and it keeps working (`TestCrashDuringRestore`) |
| Full-stack headline: 10,000 seeds, 0 violations, 0 unknown, 0 stuck | Yes, all 10,000 valid (`results/m10-headline.md`) |
| Every planted bug B01 to B15 caught on the full stack | 13 of 15 by random full-stack seeds; B13 and B15 only by the storage tests (`results/full-stack-planted-bugs.md`). Not fully met; reasons in that file |
| Median simulated run at most 250 ms of wall time | 126 ms |

## Tests

```
$ go test -v ./internal/kv/      # LsmSM
--- PASS: TestLsmSMMatchesMemSM (2.92s)
--- PASS: TestCrashDuringApplyBatch (0.38s)
--- PASS: TestSnapshotStreamWhileWriting (0.26s)
--- PASS: TestCrashDuringRestore (0.12s)
--- PASS: TestSessionsSurviveReopen (0.56s)
ok  	github.com/jsm05/quorum/internal/kv	4.248s

$ go test -v ./internal/node/    # restart reconciliation
--- PASS: TestRestartReconciliation (0.00s)
    --- PASS: TestRestartReconciliation/engine_behind_log (0.00s)
    --- PASS: TestRestartReconciliation/engine_equal_to_log (0.00s)
    --- PASS: TestRestartReconciliation/engine_ahead_of_log (0.00s)
--- PASS: TestSnapshotAndRestartLSM (0.00s)
ok  	github.com/jsm05/quorum/internal/node	0.005s

$ go test -v -run FullStack ./internal/raftsim/
    fullstack_test.go:31: 300 seeds: at least 31895 flushes and 15920 compactions; 3100 state machine restores checked by INV-11
--- PASS: TestFullStackHeadlineSeeds (35.84s)
    fullstack_test.go:52: 300 seeds: 2959 snapshot installs
--- PASS: TestFullStackSnapshotHeavy (35.20s)
ok  	github.com/jsm05/quorum/internal/raftsim	71.037s
```

| Test | What it shows |
|---|---|
| T10.1 `TestLsmSMMatchesMemSM` | Same log through both state machines: same results, hash and snapshot bytes |
| T10.2 `TestCrashDuringApplyBatch` | Crash at every op of one apply plus checkpoint, 20 seeds: the applied index always matches the state (a mutation that writes the index in its own batch fails at seed 9) |
| T10.3 `TestRestartReconciliation` | Engine behind the log (replayed), equal (nothing to do), ahead (log dropped, Raft starts at the engine) |
| T10.4 `TestSnapshotStreamWhileWriting` | A snapshot pinned, then 300 more writes with flushes and compactions underneath: the stream still gives the pinned state, and both state machines restore it |
| T10.5 `TestCrashDuringRestore` | Crash at every op of the pointer switch: old engine or new, never neither |
| T10.6 `TestFullStackSnapshotHeavy` | 300 snapshot-heavy seeds on 4 KiB memtables, 2,959 installs, INV-12 never fires |
| T10.7 `TestSessionsSurviveReopen` | After a crash, sessions and items equal the twin's, and retries are still deduplicated |
