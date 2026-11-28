# Reference run: GitHub-hosted runner, 4 vCPU

`make bench-reference` on a GitHub-hosted runner (workflow `bench`, run
46127071657), code at `6971312` (system code as in v1.1.0). Raw: `suites.jsonl`,
`failover.json`, `lsm.json`, `recovery.json`, `rig.txt`, `leader-3D.pprof`,
`bench.log`. Full EVAL durations: 20 s warm-up, 60 s closed-loop runs, 120 s
open-loop runs, 3 repetitions.

Machine: AMD EPYC 9V74, 4 vCPU, 15.6 GB, ext4 on the runner's cloud disk.
fsync probe p50 0.28 ms, p95 0.64 ms, p99 61.7 ms, max 136 ms: fast in the
middle, with slow outliers.

A first attempt on a laptop under WSL2 is in `../laptop-wsl2-partial/`: fsync
p50 1.8 ms, and the laptop slept for 11 hours in the middle, so it is not used.

## Throughput (closed loop, median of 3, min to max)

| Workload | Nodes | Config | Peak | Best sessions |
|---|---|---|---|---|
| W1 | 3 | D | 1,809 (1,506 to 1,854) | 32 |
| W1 | 3 | L | 1,897 (1,714 to 1,903) | 32 |
| W1 | 5 | D | 1,388 (1,353 to 1,479) | 512 |
| W1 | 5 | L | 1,234 (1,200 to 1,330) | 8 |
| W2 (50% reads) | 3 | D | 3,056 ops/s (2,870 to 3,346) | 128 |
| W3 (inserts, 100,000 preload) | 3 | D | 1,923 (1,777 to 2,045) | 32 |
| W1, batch cap 1 (A1) | 3 | D | 1,887 (1,813 to 1,921) | 128 |

## Latency (open loop, median of 3 runs per percentile, ms)

| Workload | Nodes | Load | p50 | p95 | p99 | p99.9 | max | Valid |
|---|---|---|---|---|---|---|---|---|
| W1 | 3 | 25% | 3.6 | 214 | 1,106 | 1,991 | 3,230 | 3 of 3 |
| W1 | 3 | 50% | 3.9 | 326 | 578 | 831 | 5,948 | 3 of 3 |
| W1 | 3 | 75% | 214 | 2,179 | 2,834 | 3,260 | 4,844 | 1 of 3 |
| W1 | 5 | 25% | 3.8 | 305 | 1,057 | 1,630 | 2,180 | 3 of 3 |
| W1 | 5 | 50% | 39.7 | 3,424 | 4,489 | 5,276 | 6,956 | 3 of 3 |
| W1 | 5 | 75% | 104 | 3,129 | 3,916 | 4,817 | 6,264 | 2 of 3 |
| W2 reads | 3 | 50% | 17.3 | | 2,310 | | | 2 of 3 |
| W2 writes | 3 | 50% | 18.6 | | 2,277 | | | 2 of 3 |
| W3 | 3 | 50% | 29.8 | 2,507 | 5,341 | 6,193 | 9,989 | 3 of 3 |

## Other results

- Failover (200 leader kills, 3 nodes, D): p50 593 ms, p95 981, p99 1,122, max
  1,237; no election needed more than one term.
- Storage engine (1,000,000 keys of 100 B): present-key reads p50 4 µs, p99
  20 µs; absent keys p99 5 µs; 0.037 data blocks per absent-key lookup with
  bloom filters, 4.54 without.
- Recovery (100,000 items, 102 MB per node): restart of a follower to caught
  up 0.08 s; a follower that missed 30,000 writes caught up through
  InstallSnapshot in 3.1 s.
- Bytes the leader sends to its peers per committed entry: 501 (W1-3L) and
  486 (A1), stable here; 2,158 for W3, whose entries carry the 1 KB item.

## What it says

1. **Not CPU-bound.** Twice the CPUs of the M13 workspace gave the same peak
   (1,809 vs 1,774), and the leader's profile at peak shows 16.1 s of CPU in
   30.2 s, about half a core, with the event loop at about a fifth of a core.
   34% of the leader's CPU is syscalls (socket writes, fsync).
2. **Group commit does not change the peak.** Batch cap 1 gave 1,887 against
   1,809 with natural batching, so batches are not forming where they would
   help.
3. **The tail is real.** Hundreds of milliseconds at 3 nodes and seconds at 5
   on an otherwise idle 4-vCPU machine. The disk's own fsync p99 of 62 ms is
   part of it but not seconds' worth.

The working hypothesis for the next milestone: each follower fsyncs once per
AppendEntries message it handles, so the cluster runs at roughly one fsync
round per batch no matter how many cores there are, and a slow fsync on either
follower stalls everyone queued behind it. To be checked, not assumed.
