# Reference run after compaction pacing (v1.3.0): GitHub-hosted runner, 4 vCPU

`make bench-reference` on a GitHub-hosted runner (workflow `bench`, run
46235027427), code at `71f877b` (compaction pacing and the snapshot fix).
Same durations and runner type as `../m13-reference/` (v1.1.0) and
`../m16-reference/` (M16). Raw: `bench.log` (the job's output: every
repetition, the failover trials, the LSM and recovery JSON, the rig). The
JSON files the script writes are in the run's `bench-reference` artifact.

**Not the same machine as the earlier runs.** This runner got an Intel Xeon
6973P-C; the v1.1.0 and M16 runs got an AMD EPYC 9V74. Its disk was also
calmer: fsync p50 0.38 ms, p99 0.66 ms, p99.9 3.7 ms, max 5.3 ms, against
p99 2.7 ms, p99.9 53 ms and max 89 ms on the M16 run. So the change from the
M16 column is the compaction fix plus a different CPU and disk. The
same-machine evidence for the fix is the build-VM before and after in
`../m16/README.md`; peak throughput did not move there, so the higher peaks
here are mostly the machine.

| | v1.1.0 | M16 | v1.3.0 |
|---|---|---|---|
| Peak, W1, 3 nodes, D | 1,809 | 4,445 | 5,756 |
| Peak, W1, 3 nodes, L | 1,897 | 4,488 | 6,703 |
| Peak, W1, 5 nodes, D | 1,388 | 3,179 | 3,848 |
| Peak, W1, 5 nodes, L | 1,234 | 3,300 | 4,012 |
| Peak, W2 (ops/s), 3 nodes | 3,056 | 6,625 | 10,511 |
| Peak, W3, 3 nodes | 1,923 | 3,356 | 4,899 |
| Batch cap 1 (A1), 3 nodes | 1,887 | 1,924 | 2,025 |
| W1 3D at 50% of peak: p50 / p99 | 3.9 / 578 ms (905/s) | 6.9 / 1,122 ms (2,222/s) | 3.8 / 23 ms (2,878/s) |
| W1 5D at 50% of peak: p50 / p99 | 39.7 / 4,489 ms (694/s) | 12.9 / 1,696 ms (1,590/s) | 3.9 / 25 ms (1,924/s) |
| W2 at 50%: p50 / p99, all ops | 17-19 / 2,277-2,310 ms | 5.0 / 502-514 ms | 3.5 / 19 ms |
| Failover p50 / p99 | 593 / 1,122 ms | 596 / 1,222 ms | 570 / 1,099 ms |
| Snapshot catch-up (about 100 MB) | 3.1 s | 3.2 s | 3.0 s |

Latencies are the median of three 120 s open-loop repetitions. The three
repetitions agree this time: W1 3D at 50% gave p99 21, 23 and 26 ms (M16:
1,860, 204 and 1,122 ms), 5D gave 25, 25 and 27 ms (M16: 1,696, 367 and
9,110 ms). At 75% of peak, 3D p99 was 31 to 61 ms and 5D 70 to 112 ms.

Leader engine during W1: write amplification 4.7 to 4.8 (W3: 13.1).
Leader bytes sent to peers per committed entry: 1,001 to 1,395 (W1), 487
to 540 (W2, A1).
