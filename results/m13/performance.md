# M13 performance at the shipped defaults (workspace smoke numbers)

Raw data: `final.jsonl` (one JSON object per suite, every repetition), `rig.txt`,
`leader-3D.pprof`, `failover.json`, `lsm.json`, `recovery.json`, `w3-3D.log`.
Ablations and the fault suites behind each optimisation: `ablations.md`,
`suites/`.

**These are workspace numbers, not reference-rig numbers** (EVAL 5.1). Rig: Intel
Xeon @ 2.10 GHz, 2 shared vCPUs, 7.8 GB RAM, ext4 on a virtual disk, Linux 6.18,
Go 1.24.7, fsync probe p50 0.22 ms, p99 0.39 ms. All nodes and the load generator
share the 2 vCPUs, so 5 nodes get less CPU each than 3. Durations are shortened
from EVAL 5.3 and 5.4: 5 s warm-up, 15 s closed-loop runs, 30 s open-loop runs, 3
repetitions. quorumd built from `d18b173` (system code as in `db5d90f`, all six
optimisations on) for the W1, W2 and A1 suites, and from `eff1d2b` (adds the
Restore fix and a bytes-sent metric) for the follower breakdown and W3.

To rerun everything on a real machine, see "Reference rig" at the end.

## Throughput (W1, closed loop)

| Nodes | Config | Peak writes/s (median, min to max) | Best `C` | Errors |
|---|---|---|---|---|
| 3 | L | 1,514 (1,421 to 1,630) | 512 | 0 |
| 3 | D | 1,774 (1,717 to 1,874) | 512 | 0 |
| 5 | L | 1,063 (1,007 to 1,070) | 128 | 0 |
| 5 | D | 1,211 (1,205 to 1,219) | 512 | 0 |

Config L (no injected delay) comes out slower than D at 3 and 5 nodes. On 2
shared vCPUs the injected 0.5 ms each way makes the leader batch more entries per
AppendEntries and per fsync, which saves CPU, and CPU is the limit here (the
leader's profile shows it using 0.43 of a core while the machine is saturated by
3 nodes and 512 client sessions). On a real multi-core rig I expect L above D.

Per session count (median of 3, writes/s): 3D: 327, 1,380, 1,636, 1,724, 1,774 for
C = 1, 8, 32, 128, 512. 5D: 325, 929, 1,056, 1,188, 1,211. One session gets about
330 writes/s at config D, i.e. about 3 ms per write.

## Latency (W1, config D, open loop, ms)

Rates are fractions of each configuration's own peak; latency from the scheduled
arrival; median of 3 runs for each percentile, max is the largest.

| Nodes | Load | Rate/s | p50 | p95 | p99 | p99.9 | max | Valid runs |
|---|---|---|---|---|---|---|---|---|
| 3 | 25% | 444 | 3.5 | 10 | 79 | 114 | 129 | 3 of 3 |
| 3 | 50% | 887 | 3.9 | 264 | 387 | 481 | 525 | 3 of 3 |
| 3 | 75% | 1,331 | 13.1 | 545 | 643 | 725 | 819 | 0 of 3 |
| 5 | 25% | 303 | 3.9 | 33 | 81 | 173 | 205 | 3 of 3 |
| 5 | 50% | 605 | 4.6 | 569 | 766 | 831 | 925 | 2 of 3 |
| 5 | 75% | 908 | 14.8 | 872 | 987 | 1,286 | 1,513 | 3 of 3 |

At 75% on 3 nodes the server did not keep up with the schedule (achieved 1,301 to
1,314 of about 1,331/s), so those runs are invalid under EVAL 5.4 and are shown
only for the shape. One 5-node 50% run missed by 1.7%.

**W2 (50% linearizable reads, 50% W1), 3 nodes, D:** peak 2,989 ops/s at C = 128
(2,953 to 3,082). Open loop at 50% (1,495/s): reads p50 3.6 ms, p99 522 ms;
writes p50 4.0 ms, p99 528 ms; 2 of 3 runs valid. Reads cost about the same as
writes because a ReadIndex read waits for a heartbeat round to a majority, which
is the same round trip a write waits for.

## Where the time goes (3 nodes, D, W1, 50% load)

Server-side histograms on the leader, over the three 50% runs:

| Phase | p50 ms | p99 ms |
|---|---|---|
| Queue wait (request queued until the loop takes it) | 0.10 | 15 |
| Leader WAL fsync | 0.37 | 4.5 |
| Commit wait (proposed until committed) | 3.7 | 466 |
| Whole write inside the server | 3.9 | 467 |
| Leader event-loop turn | 0.06 | 1.2 (max 145) |

And on the followers (second run with the breakdown on both followers): fsync p99
4.2 ms (max 77), loop turn p99 2.9 ms (max 104).

- **At p50** a write is 0.1 ms in the queue, 0.4 ms in the leader's fsync, and the
  rest waiting for a follower: 1 ms of injected round trip plus the follower's
  fsync and loop turn. That adds up to the 3.9 ms measured.
- **Above p99** nearly all the time is commit wait, and it is not explained by any
  single fsync or loop turn on any node: those top out at 77 ms and 145 ms, while
  commit wait reaches 466 to 710 ms. What is left is the path between nodes and
  CPU scheduling on 2 shared vCPUs. The transport drops messages when a peer queue
  (1,024) is full and the loop drops peer messages when its inbox (4,096) is full
  (counters `quorum_transport_dropped_total`, `quorum_loop_dropped_messages_total`);
  a dropped AppendEntries is only repaired by the next message or heartbeat. I did
  not isolate this in the session; it is the first thing to look at on the
  reference rig.

## Leader CPU profile at peak (3 nodes, D, 512 sessions)

`leader-3D.pprof`, 13.2 s, 5.6 s of samples (0.43 cores). Top five, by cumulative
share of the leader's CPU:

| # | Where | Share | What it is |
|---|---|---|---|
| 1 | `syscall` (write 49%, fsync 35%, read 11%) | 22% flat | Socket writes to peers and clients, the WAL fsync, socket reads |
| 2 | `kv.(*LsmSM).Apply` | 19% | Applying entries: the conditional read (`lsmStore.get`, 8%, mostly JSON decode of the item) and the engine write |
| 3 | `net/http` serving, `serveWrite` | 12% | HTTP and JSON for client requests |
| 4 | `lsm.(*DB).MaintainSome` | 11% | Step compaction (A5) between loop turns |
| 5 | GC (`gcBgMarkWorker`) | 10.5% | Garbage collection, driven by JSON decoding and per-request allocations |

Before A4 the top item was 37% `syscall` from fsyncs of commit-only hard-state
records; A4 removed those.

## Group commit on the shipped config (A1)

Batch cap 1 at C = 128 on the shipped config: 1,550 writes/s (1,490 to 1,574)
against 1,724 (1,629 to 1,740) with natural batching, −10%. Much less than I
predicted: with one entry per fsync the fsync is only 0.2 to 0.4 ms on this disk,
and the leader is CPU-bound, not disk-bound.

## Workload W3 (idempotent insert, absent-key lookups): did not complete

Every W3 write inserts a new 1 KB item, so the state grows by about 1.7 MB/s.
With a 100,000-item preload: C = 32 gave 1,688 writes/s (1,625 to 1,779), and the
first two C = 128 runs 1,783 and 1,742. Then the cluster entered the snapshot
cascade in FAILURE_LOG: a follower fell behind the log, the leader stopped its
loop for seconds to build a snapshot of a few hundred MB, leadership moved, and a
node was killed by the kernel at 3.2 GB. The 512-session runs measured 23 to 283
writes/s with p99 above 6 s. The first attempt, with the 300,000-item preload
EVAL 5.2 asks for, hit the same cascade during the preload and found the Restore
write-stall bug (fixed in `afd17d5`). Logs: `w3-3D.log`,
`w3-3D-preload300k.log`.

So the headline workload is W1, whose state stays at 100,000 items. Quorum as
built cannot serve a state that grows past a few hundred MB while one follower is
behind; that is now in the README limitations.

## Replication cost

Leader bytes sent to its peers per committed entry under W1: 491 (118,740,689
bytes for 241,724 entries, both followers together). A W1 entry carries the
update (`add -1 to balance if balance >= 1`), not the 1 KB item, so this is far
below the 1.2 KB per follower the cost model assumed.

## Storage engine (EVAL 7)

| Metric | Value | Source |
|---|---|---|
| Write amplification under W1 (leader, 10 min) | 4.75 | `final.jsonl` W1-3D `leader_engine` |
| Space amplification after the run | 1.26 | same |
| Files per level at the end | L0 0, L1 4, L2 54, L3 10 | same |

| Point read, present key, 1,000,000 keys of 100 B (p50 / p99) | 5 µs / 48 µs | `lsm.json` |
| Point read, absent key (p50 / p99) | under 1 µs / 7 µs | same |
| Data blocks read per absent-key lookup, filters on / off | 0.037 / 4.54 | same (bloom benefit: 121x fewer block reads) |
| Bloom false positive rate | 0.825% (M8) | `results/m8-lsm.md` |
| Engine-only load of 1,000,000 keys: write amp, space amp | 6.38, 1.07 | `lsm.json` |
| Longest write stall during W1 | none: with step compaction (A5) no write waited on L0 in the W1 runs; the leader's longest loop turn was 145 ms | `final.jsonl` |
| Restart of a follower with 102 MB of state, to caught up | 0.08 s | `recovery.json` |
| Snapshot transfer: follower down for 30,000 writes (log cut 3 times past it), restart to caught up | 66 s for about 100 MB (1.5 MB/s) | `recovery.json` |

EVAL 7 asks for recovery and snapshot transfer with 1 GB of state. That was not
possible here: on this machine a state past a few hundred MB triggers the
snapshot cascade (FAILURE_LOG), and the 66 s transfer at 100 MB is the reason.
Snapshot chunks go one at a time (64 KiB, stop-and-wait), so the transfer is
bounded by round trips and loop turns, not bandwidth. At 1,700 writes/s the
10,000-entry log window is about 6 s, ten times shorter than the transfer.

The first version of the snapshot measurement wiped the follower's disk and
never finished: the leader ignores rejections below what it already knows a
follower holds. That is correct Raft (a node never loses acknowledged
entries), so the benchmark changed, not the code.

## Failover (EVAL 6)

3 nodes, config D, 500 writes/s open loop from 16 sessions through the real
client, 200 leader kills (`kill -9`) at a random point between heartbeats.
`failover.json`, one line per trial.

| | p50 | p95 | p99 | max |
|---|---|---|---|---|
| Failover time (kill to first success of a write sent after it), ms | 603 | 990 | 1,067 | 1,085 |
| Unavailability window (last success before to first after), ms | 604 | 992 | 1,068 | 1,091 |
| Detect (kill to first PreVote) | 451 | 593 | 610 | 662 |
| Elect (first PreVote to leader) | 63 | 489 | 577 | 718 |
| Commit (leader to its no-op committed) | 3 | 5 | 5 | 6 |
| Client (no-op committed to first client success) | 24 | 91 | 160 | 206 |

Elections needing more than one term: 0 of 200 (PreVote). Detect is the
election timeout: a random 300 to 590 ms after the last heartbeat (heartbeats
every 50 ms). Elect is
a few ms in 112 of 200 trials and over 100 ms in the other 88: the first
follower to time out asks for pre-votes, and the other follower refuses until
its own timer has also expired (it heard from a leader recently, which is what
stops a disrupting node). So the slow tail of failover is the gap between the
two followers' timers.

The failover benchmark first waited for every node's state hash to match before
each kill. Under continuous load the hashes never match at one instant, so each
trial sat out most of a 30 s timeout (2 trials in 6 minutes). It now waits until
every node has applied what the leader had committed.

## Reference rig

The README numbers are meant to come from a dedicated machine (EVAL 5.1, open
question Q1). Everything above reruns with:

```bash
make bench-reference   # about 2 hours; writes results/m13-reference/
```
