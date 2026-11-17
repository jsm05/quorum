# Decisions log

Anything decided during a build session that differs from, or adds detail to, DESIGN.md. Newest at the bottom.

| Date | Milestone | Decision | Why | Changes DESIGN.md? |
|---|---|---|---|---|
| 2026-11-17 | M1 | Module path is `github.com/jsm05/quorum`, `go 1.24` in go.mod, Porcupine v1.3.1 vendored in `vendor/`. | The chat workspace cannot reach the Go module proxy (RISKS R-ENV-1). Vendoring means later sessions build offline. | No |
| 2026-11-17 | M1 | CI runs `go test -short`, the per-push subset. `make test` locally runs the full counts. | TEST_SPEC section 1: per-push CI runs a tenth of each count. | No |
| 2026-11-17 | M1 | The `Recorder` stamps operations from its own counter (+1 per call), not a clock. | In the simulator this is exactly real-time order. In M12 the lock decides the order, which can only widen intervals, never invent a violation. | No |
| 2026-11-17 | M1 | Debit and Credit return the new value, and the model checks it. A comparison on a missing attribute is false, and ADD on a missing attribute starts at 0, as in DynamoDB. | Makes double-applies and lost writes visible in the reply itself, not only in later reads. | No |
| 2026-11-17 | M1 | The five broken fakes are all caught on the first history. | They are deliberately blunt. Harness sensitivity is measured later with planted bugs (EVAL section 3), which include subtle ones. | No |
| 2026-11-17 | M2 | F3 is "crash between events" (a power cut at an arbitrary moment). Lost directory entries are counted separately (`lost_dir_entries`) so we can see that crashes really undo creates and renames. | TEST_SPEC defines F3 as "unsynced directory operations lost", which every CrashFS crash does. A separate crash flavour plus a counter makes it measurable. | No |
| 2026-11-17 | M2 | `MkdirAll` in CrashFS is durable at once. `Create` on an existing file truncates in place (like `O_TRUNC`), and the truncation is not durable until `Sync`. | Directories are created once at startup. In-place truncation matches POSIX more closely than swapping the inode. | No |
| 2026-11-17 | M2 | The nemesis skips faults that mean nothing for the cluster size (partitions with 1 node, bridge with fewer than 3), so they are not counted. Ending any partition fault heals all links. | Counting a no-op fault would inflate the coverage numbers. One heal-all keeps the schedule simple. | No |
| 2026-11-17 | M2 | Simulator tests use 20 s fault windows. The CLI default is 60 s (EVAL section 2.2). | Keeps `make test` around 14 s with `-race`. | No |
| 2026-11-17 | M2 | The last M2 step (host, nemesis, run loop, toys) was committed with its tests in the same commit, not tests first. | The tests needed the whole API to compile; writing stubs for it all would have doubled the work for no review value. Earlier steps were tests first. | No |
