# M16: batching on the loop, and not proposing stale requests

The 4-vCPU reference run (`../m13-reference/`) showed three things: twice the
CPUs gave the same peak, the p99 tail was hundreds of milliseconds to seconds
on an idle machine, and on a laptop with a slow disk (fsync p50 1.8 ms) the
cluster collapsed to 0 writes/s at 512 sessions. All numbers here are from the
2-vCPU workspace (smoke numbers); the reference rerun is the `bench` workflow.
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

## Results (W1, 3 nodes, config D, workspace)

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
checked, all definite, 884 faults. On the same seeds and the same workspace,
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
p99 of 62 ms; on the workspace the same code has a p99 of 28 ms at 887/s. The
tail on this runner is the open problem now.

Failover: p50 596 ms, p99 1,222 ms. Snapshot catch-up for 109 MB: 3.2 s.
