# M15: snapshot streaming

Fixes the open bug from M13: past a few hundred MB of state, a follower that
fell behind the log never caught up, and the leader stalled building
snapshots (FAILURE_LOG, "snapshot cascade"). Workspace numbers again: 2 shared
vCPUs for every node and the load generator, labelled as smoke numbers.

## The bug, reproduced first

`TestLaggingFollowerCatchesUpUnderLoad` (node package): 300 KB of state in
1 KiB chunks, a checkpoint every 25 rounds, a follower that missed 200 writes.

| | Caught up | Snapshot chunks sent |
|---|---|---|
| v1.0.0 (`30c0698`, test only) | never, in 3,000 rounds | 4,947,031 |
| M15 | after 68 rounds | 482 |

The v1.0.0 transfer sent one chunk per round trip, restarted from chunk 0 at
every checkpoint, and every heartbeat started another copy of it.

## What changed

- Chunks are numbered and streamed up to 8 ahead of the follower's
  acknowledgement; only the unacknowledged ones are kept to resend.
- A transfer keeps its snapshot when newer ones are taken, and the log is not
  cut past any snapshot in flight.
- Every transfer has a name; a follower starts over on a new one.
- LsmSM streams raw engine records from a pinned iterator, and the follower
  writes them straight into a new engine directory. Neither side holds the
  whole state.

Commits: `7cb7bcb` (streaming), `81c18fa` (simulator chunks), `2866091`
(three fixes from the fault suite).

## Fault suite

| Run | Commit | Result |
|---|---|---|
| First | `81c18fa` | 2 Illegal: seed 1827 (a follower never caught up: reordered acks restarted the transfer, then a follower stalled a new transfer of the same snapshot) and seed 5899 (a crash during a chunk read panicked). Three bugs, all fixed with tests (FAILURE_LOG) |
| Rerun, from the start | `2866091` | **10,000 of 10,000 Ok**, 16,619,611 operations, 313,565 faults, 12,897 snapshot installs; **15 of 15 planted bugs** |

The simulator now sends snapshots in 64-byte chunks, so every transfer is many
chunks and loss, duplication, reordering and crashes land in the middle of
them. Median wall time per run went from 214 to 290 ms.

Planted bugs caught by random seeds: 12 of 15 (B04, Figure 8, is caught again,
at seed 372). B13, B14 and B15 are caught by their storage tests
(`suites/notes.md`).

## Real processes

Same campaign as M12 and M14 on the M15 code (`327e675`, system code as in
`2866091`): 100 runs, 70 with 3 nodes and 30 with 5, 45 s each, two campaigns
side by side. **100 of 100 Ok**, 3,490,937 operations checked, all definite,
890 faults (SIGKILL 118, SIGSTOP 120, isolate 123, minority cut off 135, one-way
loss 132, delays 128, resets 134). Fewer operations than M14's 4,302,581 on the
same seeds: the workspace is slower today (see the A/B below). Raw:
`chaos.jsonl`.

## Snapshot transfer and recovery

`recovery-100k.json`, `recovery-1m.json`. A follower is killed, the cluster
takes 30,000 writes (the log is cut three times past it), and the follower
restarts and catches up through InstallSnapshot.

| State | v1.0.0 | M15 |
|---|---|---|
| About 100 MB (100,000 items) | 66 s (1.5 MB/s) | 4.0 s |
| About 1.1 GB (1,000,000 items) | not reachable (cascade) | 39 s (about 28 MB/s) |

Restart of a follower to caught up, with 1 GB: 0.46 s in one run (it was caught
up when killed) and 35 s in the other (it was already behind and needed a
snapshot). During the 11-minute preload one follower fell behind and installed
9 full snapshots (11 installs in the whole run); the cluster kept serving. In the first 1 GB attempt
(`recovery-1m-first-attempt.log`) a write in the 30,000-write phase passed the
10 s client deadline, so for over 10 s the leader and the remaining follower
could not commit; the logs were not kept, so the cause is not known. It did not
happen in the rerun.

## W3 at the full 300,000-item preload (`w3-3D.log`, `suites.jsonl`)

Did not complete in M13. Now:

| | |
|---|---|
| Preload | 300,000 items in 3 min 8 s (4 min 13 s in M13, with the cascade) |
| Peak (closed loop) | 1,437 writes/s at 512 sessions (1,327 to 1,612); 1,394 at 128; 1,384 at 32 |
| Open loop at 50% (718/s) | two runs p50 4.1 and 4.3 ms, p99 831 and 905 ms; one run p99 6,980 ms with a 9.2 s max |
| Engine | write amplification 9.18 (every write adds a key), space amplification 1.01, files per level 0 / 6 / 55 / 264 |

The 7 s stall in one open-loop run was not explained (the cluster's logs are
deleted after a suite). It is the next thing to look at with the p99 tail.

## No throughput regression (`ab-w1.txt`, `w1-3D.log`)

Today's W1 peak (1,457 writes/s at 3 nodes, D) is below the M13 run on
20 Nov (1,774). An A/B on the same machine in the same hour shows that is the
machine, not M15:

| Binary | Run 1 | Run 2 |
|---|---|---|
| M13 (`d18b173`) | 1,532 | 1,333 |
| M15 | 1,581 | 1,461 |

## Something found along the way

Bytes the leader sends to its peers per committed entry varied from 1,464 to
4,472 between identical runs, for both binaries (M13 measured 491 once). The
likely cause is the replicate-state rule that resends everything in flight
when a heartbeat sees no progress: on a CPU-starved machine, slow
acknowledgements look like loss. This may also be part of the open-loop tail.
The cost model now uses the worst value (4,472 bytes), which changes nothing in
its conclusion.
