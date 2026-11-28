# Reference run after M16: GitHub-hosted runner, 4 vCPU

`make bench-reference` on a GitHub-hosted runner (workflow `bench`, run
46166587389), code at `8eb87e2` (M16). Raw: `suites.jsonl`, `failover.json`,
`lsm.json`, `recovery.json`, `rig.txt`, `leader-3D.pprof`, `bench.log`. Same
durations and machine type as `../m13-reference/` (v1.1.0).

Machine: AMD EPYC 9V74, 4 vCPU, 15.6 GB. fsync probe p50 0.26 ms, p99 2.7 ms,
p99.9 53 ms, max 89 ms.

| | v1.1.0 | M16 |
|---|---|---|
| Peak, W1, 3 nodes, D | 1,809 | 4,445 |
| Peak, W1, 3 nodes, L | 1,897 | 4,488 |
| Peak, W1, 5 nodes, D | 1,388 | 3,179 |
| Peak, W1, 5 nodes, L | 1,234 | 3,300 |
| Peak, W2 (ops/s), 3 nodes | 3,056 | 6,625 |
| Peak, W3, 3 nodes | 1,923 | 3,356 |
| Batch cap 1 (A1), 3 nodes | 1,887 | 1,924 |
| W2 at 50%: reads p50 / p99 | 17.3 / 2,310 ms | 5.0 / 514 ms |
| W2 at 50%: writes p50 / p99 | 18.6 / 2,277 ms | 5.0 / 502 ms |
| Failover p50 / p99 | 593 / 1,122 ms | 596 / 1,222 ms |
| Snapshot catch-up (about 100 MB) | 3.1 s | 3.2 s |

The W1 open-loop tail and its run-to-run spread are discussed in
`../m16/README.md`.

Note: the first copy of this folder (commit `91aa0ec`) also carried the v1.1.0
`bench.log` and write-up, because the runner's checkout already had them in
the output folder. Both were replaced in the next commit, and the workflow now
writes to a folder that is not committed.
