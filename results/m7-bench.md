# M7: LSM baseline benchmarks

Code commit: `e09f9da`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs). Smoke numbers only; the reference rig comes at M13 (EVAL 5.1). One 100-byte put per batch.

```
$ go test -run=NONE -bench . -benchtime=2s ./internal/lsm/
cpu: Intel(R) Xeon(R) Processor @ 2.10GHz
BenchmarkApplySync-2     	 1000000	      4061 ns/op
BenchmarkApplyNoSync-2   	 1000000	      3713 ns/op
BenchmarkGet-2           	 6560964	       365.5 ns/op
BenchmarkApplySyncOSFS-2   	   15674	    158189 ns/op
```

- On CrashFS (in memory) sync and no-sync cost about the same, about 4 µs per batch: that is the engine's own cost (encode, WAL framing and checksum, skip list insert).
- On the real filesystem a synced batch costs about 158 µs: fsync dominates by about 40x. This is why group commit (M13, ablation A1) and dropping the LSM's own WAL under Raft (A3) matter.
- Get from a 10,000-key memtable: about 0.37 µs.
