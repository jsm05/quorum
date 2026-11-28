# M8: SSTables, bloom filters, flush, manifest

Code commit: `332e714`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs).

## Done-when

| Box | Result |
|---|---|
| Model test, 4 KiB memtable, crashes, 10,000 sequences | 0 differences. 21,881 memtable flushes and 40,000 recoveries (each recovery flushes what the WAL held) |
| Crash at every filesystem op of one flush | All recoveries equal the model, torn and untorn (`TestCrashDuringFlush`). Same for every op of Open (`TestCrashDuringOpen`) |
| Bloom filter, 1,000,000 keys | 0 false negatives, **0.825%** false positives (theory for 10 bits/key, 7 probes: 0.82%; bar 1.2%) |
| Flip any single byte of a table | Every read returns the right value or a checksum error; no wrong data, no silently missing key (`TestTableCorruptionIsDetected`) |
| B14 caught | Yes, see below |

## Test run

```
$ go test -count=1 -v ./internal/lsm/
--- PASS: TestFlush (0.01s)
--- PASS: TestOverwriteAcrossFlushes (0.00s)
--- PASS: TestEngineMatchesMapFlushing (0.14s)
--- PASS: TestCrashDuringFlush (0.02s)
--- PASS: TestCrashDuringOpen (0.04s)
    flush_test.go:296: 10000 sequences: 21881 memtable flushes, 40000 recoveries (each flushes what the WAL held)
--- PASS: TestCrashModelFlushing (8.15s)
--- PASS: TestManifest (0.00s)
--- PASS: TestBatchCodec (0.00s)
--- PASS: TestSkiplist (0.00s)
--- PASS: TestEngineMatchesMap (0.40s)
--- PASS: TestDeleteAndSeek (0.00s)
--- PASS: TestCrashModelSync (2.40s)
--- PASS: TestCrashModelNoSync (0.41s)
--- PASS: TestCrashDuringApply (0.00s)
--- PASS: TestClosedDB (0.00s)
--- PASS: TestTableRoundTrip (0.31s)
--- PASS: TestTableRejectsUnorderedKeys (0.00s)
--- PASS: TestTableCorruptionIsDetected (0.04s)
--- PASS: TestTableBadFiles (0.00s)
    sstable_test.go:201: false positive rate 0.825% over 1000000 absent keys
--- PASS: TestBloomRates (0.42s)
--- PASS: TestBloomGolden (0.00s)
--- PASS: FuzzDecodeBatch (0.00s)
ok  	github.com/jsm05/quorum/internal/lsm	12.369s
```

## B14: no directory fsync after renaming CURRENT

Open flushes what it recovered from the WAL, writes a new manifest, renames CURRENT.tmp over CURRENT, then deletes the old WAL segments (the WAL directory is fsynced, so that deletion is durable). Without the directory fsync after the rename, a crash right after the WAL deletion brings back the old CURRENT. It names the old manifest, which does not list the new table, so the next Open deletes that table as a stray file. The data was in the deleted WAL segments: gone.

```
$ QUORUM_BUGS=B14 go test -tags quorum_bugs -run 'TestCrashDuringOpen|TestCrashModelFlushing' ./internal/lsm/
    flush_test.go:278: crash after 22 of 23 open ops (tear false): recovered state differs from the model (20 vs 21 keys)
    lsm_test.go:245: seed 1 round 2: recovered state matches no allowed prefix (durable 63 of 64)
```

The exhaustive test hits it at crash point 22 of 23 (the op right after the WAL deletion). The random crash model hits it at seed 1.

## Read benchmarks

10 tables of 1,000 keys each, no block cache. Smoke numbers only (EVAL 5.1 reference rig at M13).

```
BenchmarkGetOldestTable-2   	  129981	     18804 ns/op
BenchmarkGetAbsent-2        	 1000000	      2066 ns/op
BenchmarkGet-2              	 6751030	       366.5 ns/op
```

- An absent key costs about 2 µs for 10 bloom checks plus the memtable (including the `fmt.Sprintf` that builds the key). No data block is read.
- A key in the oldest table costs about 19 µs: 9 bloom checks, then one 4 KiB block read, checksummed and fully decoded. Decoding the whole block on every read is the obvious cost; a block cache or in-block binary search is an M13 candidate.
