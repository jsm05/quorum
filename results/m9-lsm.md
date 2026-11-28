# M9: compaction, merging iterator, snapshots

Code commit: `41b4e15`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs).

## Done-when

| Box | Result |
|---|---|
| Model test with overwrites, deletes, snapshots and crashes, 10,000 sequences | 0 differences. 100,469 compactions; 41,735 tables seen at L2 or deeper. Pinned snapshots checked against the history throughout (`TestCrashModelCompaction`) |
| Crash at every filesystem op of one compaction | All recoveries equal the model and leave no file the manifest does not name (`TestCrashDuringCompaction`) |
| Snapshot returns the pin-time state under 10,000 later writes and compactions | Yes, both a snapshot iterator opened before the writes and one opened after (`TestSnapshotIsolation`) |
| L1 and below never overlap | Checked by the engine itself after every compaction (it fails the compaction otherwise), and by the tests after every write |
| Delete everything, compact fully: under 1 MB | 3,484,771 bytes full, 2,102 bytes after (`TestDeleteEverything`) |
| A point read opens at most L0 files + levels tables | Asserted per read in `TestReadAmplification`; for absent keys the bloom filter answered 5,634 of 5,701 table probes |
| B13 caught | Yes, see below |

## Test run

```
--- PASS: TestMergeIterMatchesModel (0.02s)
--- PASS: TestCompactionKeepsVisibleState (1.34s)
--- PASS: TestLevelInvariant (0.38s)
--- PASS: TestNoResurrection (0.00s)
--- PASS: TestSnapshotIsolation (0.04s)
--- PASS: TestReleaseSnapshot (0.00s)
--- PASS: TestCrashDuringCompaction (0.04s)
    compaction_test.go:529: 10000 sequences: 100469 compactions; 41735 tables seen at L2 or deeper
--- PASS: TestCrashModelCompaction (39.12s)
    compaction_test.go:558: disk usage: 3484771 bytes full, 2102 bytes after deleting everything and compacting
--- PASS: TestDeleteEverything (0.10s)
    compaction_test.go:595: absent keys: 5701 table probes, 5634 skipped by the bloom filter
--- PASS: TestReadAmplification (0.00s)
--- PASS: TestWriteAmplification (0.00s)
    compaction_test.go:646: write amp 8.73 (WAL 1.05, flush 1.07, compaction 6.61); space amp 1.19; 425 flushes, 421 compactions; files per level [1 3 36 0 0 0 0]
--- PASS: TestAmplificationReport (1.07s)
ok  	github.com/jsm05/quorum/internal/lsm	42.119s
```

Write stall (T9.11), production shell, under the race detector:

```
$ go test -race -v ./internal/lsmrun/
--- PASS: TestWriteStall (0.19s)
--- PASS: TestConcurrentUse (0.04s)
ok  	github.com/jsm05/quorum/internal/lsmrun	1.241s
```

## Amplification

200,000 random overwrites of 20,000 keys, 100-byte values, 64 KiB memtable, 256 KiB L1 (`TestAmplificationReport`):

| Write amp | of which WAL | flush | compaction | Space amp | Files per level |
|---|---|---|---|---|---|
| 8.73 | 1.05 | 1.07 | 6.61 | 1.19 | 1, 3, 36 (L0, L1, L2) |

Compaction is three quarters of it (6.61 of 8.73). Every L0 table spans the whole key space (writes are random), so each L0-to-L1 compaction rewrites all of L1 along with four memtables' worth of L0; and each L1 table pushed down drags the L2 tables it overlaps along with it. A bigger memtable or a larger L0 trigger would cut the first; size-tiered compaction would cut both, paid for in space and read amplification.

## B13: compaction drops a tombstone above the bottom level

```
$ QUORUM_BUGS=B13 go test -tags quorum_bugs -run 'TestNoResurrection|TestCrashModelCompaction|TestCompactionKeepsVisibleState' ./internal/lsm/
    compaction_test.go:235: seed 24: state changed by compaction
    compaction_test.go:299: deleted key came back: "old" true <nil>
    compaction_test.go:499: seed 1 round 2: snapshot iterator differs from the pinned state (19 vs 18 keys)
```

The scripted test sees the deleted key come back. The random tests catch it at seed 24 (state test) and seed 1 (crash model), but only because the test configuration pushes data below L1 with a 512-byte L1 target. With an 8 KiB target nothing reached L2, every compaction output was the bottom level, and B13 went unseen across 10,000 sequences (see DECISIONS).
