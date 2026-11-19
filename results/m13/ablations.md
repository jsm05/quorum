# M13 ablations (workspace smoke numbers)

Raw data: `ablations.jsonl` (one JSON object per variant, every repetition, rig
and commit included). Fault suites on the commits that turn each optimisation
on: `suites/`.

**These are workspace numbers, not reference-rig numbers.** Rig: Intel Xeon @
2.10 GHz, 2 shared vCPUs, 7.8 GB RAM, ext4 on a virtual disk, Linux 6.18, Go
1.24.7, fsync probe p50 0.24 ms, p99 0.81 ms. Three nodes and the load generator
share the 2 vCPUs. Durations are shortened from EVAL 5.3 and 5.4 to fit the
session: 5 s warm-up, 20 s closed-loop runs, 30 s open-loop runs, 3 repetitions
each.

## Setup

- 3 nodes, config D (0.5 ms added to every peer message each way), workload W1
  (conditional debit over 100,000 preloaded 1 KB items).
- Peak: closed loop, 128 sessions, median of 3 (min to max in brackets).
- Latency: open loop (seeded Poisson arrivals, measured from the scheduled
  arrival) at 365 writes/s, which is 50% of A0's peak, for every variant, so the
  latency columns compare the same offered load. Median of the 3 runs for each
  percentile; max is the largest of the 3.
- Every variant ran on commit e4626a2 with the switch passed as a quorumd flag.

## Results

| Variant | Change | Peak writes/s | p50 ms | p99 ms | p99.9 ms | max ms | Write amp |
|---|---|---|---|---|---|---|---|
| A0 | Baseline as built at M11 | 729 (723 to 777) | 4.8 | 2,040 | 2,507 | 3,093 | 5.29 |
| A1 | Batch cap 1 (group commit off) | 748 (731 to 773) | 4.7 | 3,228 | 3,523 | 3,634 | 5.26 |
| A2 | Leader sends AppendEntries before its own fsync | 763 (748 to 767) | 4.4 | 2,802 | 3,064 | 3,375 | 5.23 |
| A3 | LSM WAL off (the Raft log is the WAL) | 869 (817 to 900) | 4.7 | 2,638 | 2,933 | 3,118 | 4.53 |
| A4 | Lazy commit: no hard-state fsync when only Commit moved | 1,431 (1,175 to 1,474) | 4.1 | 1,516 | 1,794 | 2,948 | 5.39 |
| Final (planned) | A2 + A3 + A4 | 1,408 (1,340 to 1,474) | 8.4 | 1,679 | 1,925 | 2,532 | 4.57 |
| + A5 | Step compaction between loop turns | 1,389 (1,274 to 1,395) | 8.4 | 2,114 | 2,376 | 2,637 | 4.65 |
| + A6 | Lazy snapshots | 1,872 (1,768 to 1,926) | 3.5 | 194 | 424 | 496 | 4.60 |
| **Shipped** | A2 + A3 + A4 + A5 + A6 | **1,944 (1,860 to 1,969)** | **3.5** | **46** | **72** | **212** | 4.58 |

One of A1's three open-loop runs is invalid (achieved 358.9 of 362.6 scheduled
writes/s, 98.96%, under the 99% rule); the other two are valid and the medians
above include all three. Every other run is valid. No variant had errors.

## What the numbers say

1. **Batching was not the limit at A0.** A1 (one entry per fsync) has the same
   peak as A0. At A0 the leader was not waiting on the disk; it was waiting on
   itself (point 3).
2. **A2 and A3 did little on their own here.** A2 overlaps the leader's fsync
   with the network, but the fsync is 0.24 ms and the network round trip is 1 ms,
   so there is little to hide. A3 removes the engine's own WAL write and fsync per
   batch: +19% peak and write amplification from 5.3 to 4.5.
3. **The leader CPU profile found the real cost.** 37% of leader time was
   `syscall` from fsyncs of hard-state records that only moved Commit. Commit is
   volatile in Raft (Figure 2 of the paper), so A4 stops persisting it on its own:
   peak roughly doubles.
4. **The tail came from the event loop, not the disk.** The longest loop turn at
   A0 was 2.5 s. Two things ran inside a turn: whole LSM compactions inside a
   write, and building a snapshot (a full JSON copy of the state) when the log
   reached its threshold. A6 builds snapshot data only when a follower actually
   needs it, and A5 splits compaction into 64 KiB steps between turns. With both,
   the longest turn fell from 2,544 ms to 120 ms and open-loop p99 at the same
   offered load from 2,040 ms to 46 ms.
5. A5 alone looks slightly worse than without it (p99 2,114 vs 1,679 ms) because
   snapshot builds still dominate the tail; it only pays once A6 removes those.

## Longest event-loop turn (leader, ms)

| A0 | A1 | A2 | A3 | A4 | Final | +A5 | +A6 | Shipped |
|---|---|---|---|---|---|---|---|---|
| 2,544 | 2,954 | 2,565 | 2,553 | 2,123 | 2,269 | 2,149 | 573 | 120 |

## Fault suites

Each optimisation was turned on in its own commit, with quorumd's default and
the full-stack simulator changed together. See `suites/summary.txt` and
`suites/notes.md`.
