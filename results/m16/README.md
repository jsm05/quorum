# M16: batching on the loop, and not proposing stale requests

The 4-vCPU reference run (`../m13-reference/`) showed three things: twice the
CPUs gave the same peak, the p99 tail was hundreds of milliseconds to seconds
on an idle machine, and on a laptop with a slow disk (fsync p50 1.8 ms) the
cluster collapsed to 0 writes/s at 512 sessions. All numbers here are from the
2-vCPU build VM (smoke numbers); the reference rerun is the `bench` workflow.
Raw: `suites.jsonl`.

## What was wrong

Measured before changing anything (M15 bench data, `../m13/final.jsonl`,
W1-3D-followers): at 887 writes/s each follower did **0.99 fsyncs per entry**
(93,981 fsyncs for 93,080 writes). The server batched client requests into one
`node.Batch`, but each peer message went through the loop on its own. A
follower handled every AppendEntries with its own WAL write and fsync. After a
single slow fsync it had a queue of messages, and it worked through them one
fsync at a time while every commit waited for it: the tail followed the
slowest fsync, multiplied by the queue it built. More cores could not help.

The collapse was a second problem. Under overload a request sat in the queue
past the client's 1 s attempt timeout, the client retried, and both attempts
became log entries, each replicated and fsynced. The retries kept the queue
full until almost nothing finished.

## What changed (`978f45a`, `43d5db3`)

1. The loop takes everything already waiting, peer messages and timers as well
   as client requests, into one `node.Batch` (up to 256): one WAL write and one
   fsync for all of it, and replies go out after it.
2. A request whose HTTP client has gone is dropped when the loop reaches it,
   and one that waited longer than `MaxQueueWait` (1 s) is answered 503
   ("not proposed, safe to retry") without becoming a log entry.

Both have ablation switches (`--no-peer-batch`, `--max-queue-wait=-1s`), and
`--inject-fsync-delay` adds a delay to every fsync so a slow disk can be
measured on any machine.

Tests written first and failing before the change:
`TestFollowerBatchesQueuedMessages` (a follower frozen while 50 writes commit
did 51 fsyncs to catch up; now batched), `TestStaleRequestsAreNotProposed`,
and `TestBatchedReceivesPersistOnceBeforeReplying` (node level: nothing is sent
until the one persist covering a batch is durable).

## Results (W1, 3 nodes, config D, build VM)

Fast disk (fsync p50 about 0.2 ms), 128 sessions closed loop, then 887
writes/s open loop:

| | Peak writes/s | p50 | p99 | p99.9 | max | Follower fsyncs per entry |
|---|---|---|---|---|---|---|
| Before (switches off) | 1,313 | 7.8 ms | 766 ms | 815 ms | 1,119 ms | 0.99 |
| M16 | **3,601** | 4.9 ms | **28 ms** | 70 ms | 119 ms | 0.59 |

Commit wait on the leader (proposed to committed) went from p99 964 ms to
19 ms.

Slow disk (`--inject-fsync-delay=1800us`, the laptop's fsync), closed loop,
median of 2:

| Sessions | Before | Stale drop only | Peer batching only | M16 |
|---|---|---|---|---|
| 8 | 290 | | | 610 |
| 128 | 299 | 311 | | **3,094** |
| 512 | **1** (collapse) | 4,384 | 4,079 | 3,471 |

- At 128 sessions only peer batching matters: the follower was the bottleneck
  at one fsync per message.
- At 512 sessions either change alone prevents the collapse: dropping stale
  requests stops retries from becoming log entries, and with batching the
  queue never gets old enough for retries to start.

## Things noticed, not fixed

- Batching makes some loop turns longer: the largest follower loop turn seen
  over a whole suite went from about 95 ms to about 800 ms (p99 stayed at
  5 to 6 ms). A batch could be capped by bytes or time as well as count.
- Bytes sent to peers per committed entry rose from 490 to 1,294 with
  batching on a fast disk. More heartbeats and commit-only messages per
  entry are the likely reason; it does not show in throughput.

## Real processes

Same campaign as M12, M14 and M15 on the M16 code (`43d5db3`): 100 runs, 70
with 3 nodes and 30 with 5, 45 s each. **100 of 100 Ok**, 4,340,836 operations
checked, all definite, 884 faults. On the same seeds and the same build VM,
M15 checked 3,490,937 operations, so 24% more work got done under the same
faults. Raw: `chaos.jsonl`.

## Reference rerun (4-vCPU GitHub-hosted runner)

`../m16-reference/bench.log` (workflow `bench`, run 46166587389, code
`8eb87e2`), against `../m13-reference/` (v1.1.0 code, same runner type):

| | v1.1.0 | M16 |
|---|---|---|
| Peak, W1, 3 nodes, D | 1,809 | 4,445 |
| Peak, W1, 3 nodes, L | 1,897 | 4,488 |
| Peak, W1, 5 nodes, D | 1,388 | 3,179 |
| Peak, W1, 5 nodes, L | 1,234 | 3,300 |
| Peak, W2 (ops/s), 3 nodes | 3,056 | 6,625 |
| Peak, W3, 3 nodes | 1,923 | 3,356 |
| Batch cap 1 (A1), 3 nodes | 1,887 | 1,924 |

With batching working, group commit is now worth 2.3x (4,445 against 1,924
with batch cap 1); before M16 it was worth nothing.

The tail did not follow. Open-loop p99 at 50% of the new peak (2,222/s, 3
nodes): 1,860, 204 and 1,122 ms in the three runs; at 25% (1,111/s, close to
v1.1.0's 50% of 905/s): 457, 905 and 473 ms, against 578 ms before. 5 nodes at
50% (1,590/s): 1,696, 367 and 9,110 ms. The spread between identical runs is
larger than the difference between versions, and the runner's own fsync has a
p99 of 62 ms; on the build VM the same code has a p99 of 28 ms at 887/s. The
tail on this runner is the open problem now.

Failover: p50 596 ms, p99 1,222 ms. Snapshot catch-up for 109 MB: 3.2 s.

## The tail: compaction pacing (after v1.2.0)

**Measured first.** The server now logs any event-loop turn over 100 ms with
what it did (`slow loop turn`: items, flushes, compactions, checkpoint) and
counts them (`quorum_slow_loop_turns_total`). At peak on the build VM (W1, 3
nodes, config D, 512 sessions), leader and followers alike had turns of 300 ms
to 1.3 s, and almost every one finished several whole compactions, with no
election and no snapshot.

**Cause.** With step compaction (A5) the loop calls `Maintain` once per turn,
and each call did one fixed 64 KiB step. Before M16 a turn applied a handful of
entries; after M16 it can apply 256. At about 5,000 writes/s and a write
amplification of about 5, compaction fell behind, L0 reached its stop limit,
and the next write ran compaction to completion inside `Apply`, in the loop.
The runner's slower disk makes each compaction longer, so it shows up there
even at half load.

**Fix (`git log --grep 'pace step compaction'`).** `Maintain` does compaction
work in proportion to the bytes written since its last call (12 times, above
W1's write amplification of about 5 and W3's 9 to 11), in 64 KiB steps, and
stops when there is nothing to do. A restore does not count as writes. The
test `TestCompactionKeepsPaceWithBatchedWrites` applies 20,000 writes of 1 KB in
batches of 256 with small engine sizes: 28 writes stalled before, 0 after.

Same binary flags, same machine, 2 repetitions each, 512 sessions closed loop
then 1,800/s open loop (`pacing-before.jsonl`, `pacing-after.jsonl`):

| | Before | After |
|---|---|---|
| Peak, writes/s | 4,286 / 5,130 | 4,232 / 4,482 |
| p99 at 512 sessions | 791 / 651 ms | 243 / 218 ms |
| Loop turns over 100 ms, 3 nodes | 72 (median 317 ms, max 1,282 ms) | 14 (median 117 ms, max 191 ms) |
| Whole compactions inside those turns | 114 | 9 |
| Open-loop p99 at 1,800/s | 39 / 30 ms | 88 / 39 ms |

Peak moves within the run-to-run spread. On this machine the open-loop p99 at
half load was already low and stays in the same range; the runner, where
compaction is slower, is where the tail was.

## Real processes again, and a Raft bug they found

The same 100-run campaign on the pacing commit (`43f9cfb`) gave 99 Ok and
1 Stuck (`chaos-43f9cfb.jsonl`): in seed 47 one follower stayed at commit
20,007 through the 30 s convergence wait while the other four reached
28,284. Reruns of seed 47 with progress logging reproduced it once in ten.
The leader believed the follower had everything up to 20,009 and probed at
20,010; the follower's log ended at 20,007.

The follower had acknowledged entries up to 20,009 while a snapshot at
20,007 was in flight, then replaced its whole log when the snapshot
completed, dropping entries it had acknowledged. The leader's match stayed
at 20,009, so it took every rejection after that as a stale reply. The bug
dates from M15; the pacing change only shifted the timing. Fix (`2274c88`):
when the log already has the snapshot's last entry with the same term, keep
the entries after it (Raft paper Figure 13, step 6). Test:
`TestSnapshotKeepsEntriesAfterIt`.

On `2274c88`: 10,000 of 10,000 simulation runs Ok and 15 of 15 planted bugs
(`../m13/suites/summary.txt`), and the campaign **100 of 100 Ok**, 5,255,089
operations checked, all definite, 889 faults (`chaos-2274c88.jsonl`). Seed
47 then passed 10 more reruns.

One run of that campaign (seed 78) first failed with no leader and 0
operations: the harness had given node 5 a port node 2 was already listening
on, so node 5 exited at startup. That is a harness bug (fixed, with
`TestFreePortNeverRepeats`), and the file has seed 78 rerun with the fix.

## Reference rerun after pacing (4-vCPU runner)

Run 46235027427 on `71f877b`; full table in `../m16-pacing-reference/`. The
open-loop tail is gone and the repetitions agree: W1 at 50% of peak, p99
21, 23 and 26 ms at 3 nodes (2,878/s) and 25, 25 and 27 ms at 5 nodes
(1,924/s), against 0.2 to 9.1 s after M16. Peak W1 rose to 5,756 writes/s
at 3 nodes. This runner had a different CPU (Intel Xeon 6973P-C instead of
AMD EPYC 9V74) and a calmer disk (fsync p99.9 3.7 ms instead of 53 ms), so
part of the change is the machine; peak throughput did not move with the
fix on the build VM.
