# Quorum

One DynamoDB partition, built from scratch in Go: Raft replication, an LSM storage engine, conditional writes, and an idempotent client. The main result is not the database. It is the evidence that it stays linearizable while nodes crash, disks forget and networks partition.

**At a glance**

- **0 linearizability violations** in 10,000 simulated fault runs (16.6 million operations) and 100 real-process runs with `kill -9`, pauses and partitions (5.3 million operations).
- **15 of 15 planted bugs caught**, so the zero above means something.
- **10 real bugs** found in my own code by that harness, each logged with its cause and fix. They are listed below.
- **5,756 conditional writes/s** at peak on 3 nodes (4 vCPU), **p99 23 ms** at half that load.

> **Status: finished (v1.3.0).** The 14 planned milestones plus two follow-ups the benchmarks called for: streaming snapshots (M15) and batching, overload control and compaction pacing (M16). The build plan and what "done" meant for each step: [MILESTONES.md](MILESTONES.md).

## Why I built this

At a previous internship I fixed a race by collapsing a two-step update into one conditional DynamoDB write. It worked because DynamoDB promises that a conditional write on one item is atomic and linearizable. I wanted to know what it takes to keep that promise, so I built the part underneath it and then spent most of the effort trying to break it.

I expected the hard part to be Raft, but most of my time went into making sure I'd notice when I got something wrong, and my own tests kept catching bugs in code I was sure was finished, including three in my fix for another bug. It changed what "done" means to me: not that it works, but that I tried hard to break it and couldn't.

## What it is, and what it is not

**It is:**

- A replicated key-value store with linearizable reads and DynamoDB-style conditional writes on single items.
- Raft written from scratch as a pure state machine: leader election with PreVote, log replication, snapshots, ReadIndex reads.
- An LSM engine written from scratch: WAL, skip list memtable, SSTables, bloom filters, leveled compaction.
- A client that retries safely: idempotency keys mean a retried write is applied once and returns the original answer.
- A test harness that is most of the point: a deterministic simulator, a real-process chaos runner, and a linearizability checker ([Porcupine](https://github.com/anishathalye/porcupine)).

**It is not:**

- DynamoDB. DynamoDB is sharded across many partitions, uses Multi-Paxos, and has transactions, indexes, backups, security and a team of people running it. This is one partition's worth of the idea.
- Something to run in production. See [the section below](#would-i-run-this-in-production-no).

## How it works

```mermaid
flowchart TB
    client["Client library<br/>retries, sessions, idempotency"]
    subgraph node["quorumd node (3 or 5)"]
        shell["Shell<br/>HTTP API, TCP transport, timers"]
        driver["Node driver<br/>single-threaded, deterministic"]
        raft["Raft core"]
        wal["Raft WAL"]
        kv["KV state machine<br/>conditions, sessions"]
        lsm["LSM engine"]
    end
    sim["Simulator<br/>virtual time, faulty network, forgetful disk"]
    client --> shell
    shell --> driver
    sim -.->|replaces the shell in tests| driver
    driver --> raft
    driver --> wal
    driver --> kv
    kv --> lsm
```

The one rule that shapes everything: all logic that affects correctness is single-threaded and has no hidden inputs. Time, network, disk and randomness are passed in. Production passes in the real ones. The simulator passes in fakes it controls, so any failing run replays exactly from its seed.

A conditional write, end to end:

1. The client sends the write with `(session, seq)` to the leader.
2. The leader appends it to its log and sends it to the followers while its own fsync runs.
3. Once a majority has it on disk, it is committed.
4. Every node applies it in log order: check the session table for a duplicate, evaluate the condition against the current item, write the result. The Raft log is the only WAL; the engine flushes before the log is cut.
5. The leader replies. If the reply is lost, the client retries the same `(session, seq)` and gets the stored result.

More: [DESIGN.md](DESIGN.md).

## How I tried to break it

Correctness is measured on the code tagged `v1.3.0`, performance as each table says. Raw output for every number is in [`results/`](results/).

| Tier | Runs | Operations checked | Faults injected | Linearizability violations | Inconclusive | Stuck |
|---|---|---|---|---|---|---|
| Deterministic simulation, 3 and 5 nodes, full stack on the LSM engine ([results](results/m15/README.md)) | 10,000 valid of 10,000 | 16,619,611 | 313,565 | 0 | 0 | 0 |
| Real processes: `kill -9`, pauses, partitions ([results](results/m16/README.md#real-processes-again-and-a-raft-bug-they-found)) | 100 of 100 | 5,255,089 | 889 | 0 | 0 | 0 |

Every optimisation, and every fix since, had to pass the full 10,000-seed run and the planted-bug run on the commit that shipped it ([summary](results/m13/suites/summary.txt)). Twice a suite failed (two seeds after the snapshot rewrite, one stuck real-process run after the compaction change); the bugs behind them are in the table below, and each suite was rerun from the start.

**Would the harness notice a bug?** All 15 planted bugs are caught ([full stack](results/m13/suites/bugs-snapkeep.md), [storage](results/storage-planted-bugs.md)). Random simulator seeds catch 12 through the whole system, including a stale read from a deposed leader, a double-applied retry, a condition checked too early, a vote sent before it was persisted and the Raft paper's Figure 8 commit bug. Three are caught only by targeted storage tests: a resurrected tombstone, a missing directory fsync and a WAL that trusts bad checksums. Whether random seeds hit Figure 8 depends on the schedules: it was caught, then not after M13, then caught again after M15 ([why](results/m13/suites/notes.md)).

## Bugs the harness caught in my own code

Real bugs only; the 15 planted ones are above. Full entries: [docs/FAILURE_LOG.md](docs/FAILURE_LOG.md).

| Milestone | Found by | Symptom | Root cause | Fix |
|---|---|---|---|---|
| M3 | Unit test | An isolated node's term climbed from 1 to 7 with PreVote on | A pre-candidate whose timer fired again started a real election; PreVote only covered the first timeout | Every timeout starts a fresh pre-vote |
| M4 | Unit tests (Figure 7 cases) | Followers matched the leader's log but never applied anything | Commit notifications were anchored at a match the leader had not heard back about, so followers could not use them | Anchor the commit at what the follower is known to have |
| M9 | Model test, before the first commit | Nil pointer panic in a snapshot iterator during 10,000 writes | The iterator held the level slice itself; compaction edits it in place | Iterators copy the level |
| M13 | W3 benchmark | A follower died installing a snapshot: "lsm: write stall" | With step compaction the engine refuses writes when L0 is full; `Restore` did not compact. The simulator's 5-key snapshots never filled L0 | `Restore` finishes compaction and retries (`afd17d5`) |
| M13 | W3 benchmark | Leader changed every 8 s, then the kernel killed a node at 3.2 GB | Snapshots were built on the event loop as one slice and sent one chunk per round trip; every checkpoint restarted the transfer and every heartbeat started another copy, so a lagging follower never caught up | M15: windowed, named transfers streamed from a pinned engine iterator into a new engine (`7cb7bcb`) |
| M15 | The fault suite, on the fix | A follower never caught up (seed 1827); a leader panicked (seed 5899) | Reordered acks restarted the transfer 70 times a second; a follower part-way through an older transfer of the same snapshot stalled a new one; a disk crash during a chunk read panicked instead of stopping the node | Three fixes with tests (`2866091`), suite rerun from the start |
| M16 | Slow-loop-turn logging, after the 4-vCPU p99 tail | Event-loop turns of 0.3 to 1.3 s at peak, each finishing several compactions | Once a loop turn could apply 256 entries, one fixed compaction step per turn fell behind, L0 filled, and a write ran compaction to completion inside the loop | Compaction work in proportion to bytes written |
| M16 | Real-process campaign (seed 47) | A follower stopped at commit 20,007 while the others reached 27,917 | It acked entries up to 20,009 while a snapshot at 20,007 was in flight, then replaced its whole log on install; the leader took every rejection after that as stale | Keep the entries after the snapshot index (Raft paper Figure 13, step 6) |

So far 10 real bugs, 3 of them in the fix for another. The harness also caught four bugs in itself (a port collision between chaos campaigns, two nodes in one run handed the same port, a status endpoint that hashed the whole store on the event loop, an invariant that fired before a gap in its view filled), each logged with its fix. M11 and M12 found no Quorum bugs.

## Performance

Reference runs on a GitHub-hosted runner (**4 vCPU**, 16 GB, the runner's cloud disk), full EVAL durations (20 s warm-up, 60 s closed-loop and 120 s open-loop runs, 3 repetitions, medians shown). All nodes and the load generator share the machine. Workload: conditional debit on 100,000 items of 1 KB, 0.5 ms injected each way between nodes. v1.1.0 and v1.2.0 ran on an AMD EPYC 9V74 with fsync outliers of 50 to 130 ms; the v1.3.0 run landed on an Intel Xeon 6973P-C with a calmer disk (fsync p99.9 3.7 ms), so read the last column as the fix plus a better machine ([v1.1.0](results/m13-reference/README.md), [v1.2.0](results/m16-reference/README.md), [v1.3.0](results/m16-pacing-reference/README.md), [what changed](results/m16/README.md)).

| | v1.1.0 | v1.2.0 | v1.3.0 |
|---|---|---|---|
| Peak conditional writes/s, 3 nodes | 1,809 | 4,445 | **5,756** |
| Peak conditional writes/s, 5 nodes | 1,388 | 3,179 | **3,848** |
| Peak ops/s, 50% linearizable reads (W2, 3 nodes) | 3,056 | 6,625 | **10,511** |
| p50 / p99 write latency at about 1,000 writes/s, 3 nodes | 3.9 / 578 ms | 8.0 / 473 ms | **3.2 / 15 ms** (1,439/s) |
| p50 / p99 write latency at 50% of peak, 3 nodes | 3.9 / 578 ms (905/s) | 6.9 / 1,122 ms (2,222/s) | **3.8 / 23 ms** (2,878/s) |
| p50 / p99 write latency at 50% of peak, 5 nodes | 39.7 / 4,489 ms (694/s) | 12.9 / 1,696 ms (1,590/s) | **3.9 / 25 ms** (1,924/s) |
| p50 / p99 latency at 50% of peak, reads and writes (W2, 3 nodes) | 17 to 19 / 2,277 to 2,310 ms | 5.0 / 502 to 514 ms | **3.5 / 19 ms** |

| Failover after `kill -9` of the leader (200 trials, 3 nodes) | p50 | p99 |
|---|---|---|
| Time to the next successful write (v1.3.0 run) | 570 ms | 1,099 ms |

| Snapshot to a follower that missed 30,000 writes | v1.0.0 | now |
|---|---|---|
| About 100 MB of state | 66 s | 3.0 s |
| About 1.1 GB of state | never caught up | 39 s (2 vCPU) |

Throughput: followers used to pay one fsync per message from the leader, and now everything queued shares one (v1.2.0). The tail: after v1.2.0, p99 at half load swung between 0.2 and 1.9 s from run to run. Most of it was compaction. Once a loop turn could apply 256 entries, one fixed compaction step per turn fell behind, L0 filled, and a write ran whole compactions inside the event loop. v1.3.0 paces compaction by bytes written. On one machine (the build VM, at peak) that took p99 from 651 to 791 ms to 218 to 243 ms with throughput unchanged ([pacing](results/m16/README.md#the-tail-compaction-pacing-after-v120)); on the runner the three repetitions now agree (p99 21, 23 and 26 ms at 3 nodes), though the disk there was also calmer than before.

What profiling and six optimisations did before that (M13, on the 2-vCPU build VM), at the same offered load (365 writes/s, 3 nodes):

| | Peak writes/s | p99 | Longest event-loop turn |
|---|---|---|---|
| As first built | 729 | 2,040 ms | 2,544 ms |
| Shipped | 1,944 | 46 ms | 120 ms |

The biggest wins came from profiling, not from the optimisations I planned: 37% of leader time was fsyncs of a Raft field that does not need to be durable (A4), and the multi-second tail was snapshot and compaction work inside the event loop (A5, A6). The two planned ones (send before fsync, engine WAL off) moved peak by 5% and 19%. [ablations](results/m13/ablations.md).

### What these numbers do and do not show

- "0 violations found in N runs" is evidence, not a proof. Random testing finds bugs. It cannot show there are none.
- The simulation covers everything except sockets, timers and goroutines. The real-process runs cover those, with far fewer runs.
- `kill -9` does not lose data the kernel already accepted, so missing-fsync bugs are only tested in simulation, on a filesystem that forgets everything not synced.
- All nodes ran on one machine (4 vCPU for the headline, 2 vCPU for the M13 ablations). Network delay was injected, not real. The v1.3.0 runner got a different CPU and a calmer disk than the earlier runs, so its column is not a same-machine comparison.

Full list: [TEST_SPEC.md section 7](TEST_SPEC.md#7-what-these-tests-do-not-show).

## See it for yourself

```bash
git clone https://github.com/jsm05/quorum && cd quorum
make test-short                # unit and model tests (make test for the full counts)
make headline-sim SEEDS=1-200  # 200 seeded fault runs on the full stack
make bug BUG=B01               # turn on a planted bug and watch it get caught
make demo                      # 3 local nodes: race two debits, kill -9 the leader
```

No `make`? Each target is one `go` command, listed in [Setup](#setup).

### The 90-second demo

`make demo` runs this script ([scripts/demo.sh](scripts/demo.sh)):

1. Start three nodes. `quorumctl status` shows one leader.
2. Create an account with a balance of 100. Fire two debits of 80 at the same time. One succeeds, the other gets `ConditionalCheckFailed`. The balance is 20, not -60.
3. Stream writes and `kill -9` the leader. The script prints the longest gap between successful writes after the kill (about 0.6 s on the build VM).
4. Run 50 simulated fault schedules on the full stack: 0 violations.
5. Turn on planted bug B01 (the leader reads without confirming it is still leader). The checker finds a stale read in the first few seeds.

The client's retries carry `(session, seq)`, so a write that timed out during the failover and was retried is applied once and returns its original result; that is what INV-9 and planted bug B09 check.

## Decisions worth arguing about

| Decision | Short reason |
|---|---|
| Deterministic simulation instead of threads and real time | Failures replay from a seed, and thousands of runs take minutes |
| Checker built before the system | A test that has never failed has not been tested |
| ReadIndex instead of leader leases | No dependence on clocks |
| Conditions evaluated at apply time on every replica | Evaluating earlier is a check-then-write race inside the database |
| Sessions in the replicated state | Exactly-once has to survive a leader change |
| Start with two fsyncs per write, then remove one and re-verify | Obviously correct first, fast second, with numbers for both |
| Every optimisation re-runs the full fault suite on the commit that enables it | An optimisation is a new chance to lose data |

All of them, with alternatives: [DESIGN.md section 11](DESIGN.md#11-key-decisions-and-tradeoffs) and [docs/DECISIONS.md](docs/DECISIONS.md).

## Would I run this in production? No.

A small team should use DynamoDB. With the measured throughput and prices checked on 20 Nov 2026 (us-east-1: c7g.large $0.0725/h, gp3 $0.08/GB-month, cross-AZ $0.01/GB each way; DynamoDB $0.625 per million on-demand writes, $0.00065 per WCU-hour):

- Three c7g.large nodes with 100 GB each cost $183/month before any traffic. Replication added between 491 and 4,472 bytes per write depending on the run (M15 notes); at the worst that is about $0.09 per million writes.
- On infrastructure alone Quorum beats on-demand DynamoDB above about 130 writes/s sustained, and provisioned DynamoDB (at 70% utilisation) above about 410 writes/s.
- Add a quarter of an engineer to run it ($3,300/month) and break-even moves to about 2,480 writes/s against on-demand and 7,870 against provisioned. Both are above the roughly 2,200 writes/s that 3 nodes sustain at half of peak on 2 vCPUs, the size of a c7g.large (v1.3.0 on the build VM; [pacing](results/m16/README.md#the-tail-compaction-pacing-after-v120)).

So it never pays for itself inside its own measured capacity, and getting more capacity means sharding, which is the part I did not build. The servers are cheap; the people are not. Full model and the list of what I would never build myself: [DESIGN.md section 12](DESIGN.md#12-what-i-would-never-build-in-production-and-why).

## Limitations

- One Raft group. No sharding, so one leader's disk and CPU are the ceiling.
- Fixed membership. Nodes cannot be added or removed at runtime, and a node that loses its disk cannot rejoin under the same ID.
- A follower that falls behind needs a full snapshot. At 1 GB on 2 vCPUs a heavy write burst made one follower install 9 of them, and once a write waited past the 10 s client deadline (cause not found). A larger log window, or shipping engine files instead of records, would help.
- The v1.3.0 runner numbers come from a different CPU and a calmer disk than the earlier runs; the same-machine evidence for the compaction fix is from the 2-vCPU build VM.
- Single-item operations only. No transactions, no queries, no indexes.
- No authentication, no TLS, no backups.
- Crash faults only. A disk that corrupts synced data is detected by checksum and the node stops. It is not repaired.
- Tested on one machine. No real multi-zone network, and the performance numbers are from one 4-vCPU runner and a 2-vCPU VM.

## Setup

**Requirements:** Go 1.24 or newer. Linux or macOS for the real-process fault tests (Windows: use WSL2). No other dependencies, the one library is vendored.

**Build and test**

```bash
go build ./...
go test -race -short ./...                                                     # make test-short
go run ./cmd/quorum-sim --system raft-kv --profile headline --engine lsm --seeds 1-200   # make headline-sim
QUORUM_ONLY=B01 QUORUM_ENGINE=lsm go test -tags quorum_bugs -run TestPlantedBugs -v ./internal/raftsim/   # make bug BUG=B01
```

**Run a local cluster**

```bash
make cluster          # starts 3 nodes on localhost:7001-7003, data in ./data
bin/quorumctl status
make cluster-stop
```

**Use it**

```bash
bin/quorumctl put    --key acct#1 --item '{"balance": 100}' --if 'attribute_not_exists(balance)'
bin/quorumctl update --key acct#1 --add balance=-80 --if 'balance >= 80'
bin/quorumctl get    --key acct#1
```

```bash
curl -s localhost:7001/v1/UpdateItem -d '{
  "Key": "acct#1",
  "Update": {"Add": {"balance": {"N": "-80"}}},
  "Condition": {"Cmp": {"Attr": "balance", "Op": ">=", "Value": {"N": "80"}}}
}'
```

**Fault testing**

```bash
make headline-sim SEEDS=1-10000   # Tier 1: deterministic simulation (about 25 minutes on 2 cores)
make chaos RUNS=20                # Tier 2: real processes, 45 s each
make bugs                         # every planted bug must be caught
make sim-replay SYSTEM=raft-kv PROFILE=headline ENGINE=lsm SEED=<seed>   # replay any run exactly
```

**Benchmarks**

```bash
go run ./cmd/quorum-bench rig     # record the machine and run the fsync probe
make bench-reference              # every M13 benchmark at full durations, about 2 hours
```

## Repo map

```
cmd/            quorumd, quorumctl, quorum-sim, quorum-chaos, quorum-bench, lint-core
client/         Go client library
internal/
  raft/         Raft core, a pure state machine
  wal/          segmented, checksummed log
  kv/           items, conditions, sessions, state machines (memory and LSM)
  lsm/          storage engine
  node/         single-threaded driver that wires the above together
  server/       HTTP API, TCP transport, event loop
  sim/          simulator, faulty network, nemesis
  raftsim/      simulated clusters, invariants, planted-bug tests
  check/        history, linearizability model
  chaos/        real-process runner, fault proxy, failover benchmark
  bench/        load generators, histogram, workloads
  vfs/          filesystem interface, including the one that forgets
  bugs/         planted bugs, compiled only with a build tag
docs/           decisions, failure log, known issues
results/        raw output behind every number in this file
```

## Docs

| File | What is in it |
|---|---|
| [DESIGN.md](DESIGN.md) | Who it is for, SLOs, architecture, tradeoffs, cost model, what I would never build in production |
| [MILESTONES.md](MILESTONES.md) | The build plan in sixteen milestones, with done criteria |
| [TEST_SPEC.md](TEST_SPEC.md) | Invariants, fault catalog, planted bugs, tests per milestone |
| [EVAL_AND_METRICS.md](EVAL_AND_METRICS.md) | Exactly how each headline number is measured, my predictions, and how wrong they were |
| [RISKS.md](RISKS.md) | What can go wrong and what I do about it |
| [docs/DECISIONS.md](docs/DECISIONS.md) | Every decision that differs from DESIGN.md, with the reason |
| [docs/FAILURE_LOG.md](docs/FAILURE_LOG.md) | Every real bug the harness found in my code: symptom, cause, fix |
| [docs/KNOWN_ISSUES.md](docs/KNOWN_ISSUES.md) | Smaller known issues that are not in Limitations |

## References

- Ongaro and Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf), and Ongaro's PhD thesis
- Elhemali et al., Amazon DynamoDB: A Scalable, Predictably Performant, and Fully Managed NoSQL Database Service (USENIX ATC 2022)
- Athalye, [Porcupine](https://github.com/anishathalye/porcupine)
- Kingsbury, [Jepsen](https://jepsen.io)
- Tene, How NOT to Measure Latency (coordinated omission)
- MIT 6.5840 Distributed Systems
