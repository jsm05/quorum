# Quorum

One DynamoDB partition, built from scratch in Go: Raft replication, an LSM storage engine, conditional writes, and an idempotent client. The main result is not the database. It is the evidence that it stays linearizable while nodes crash, disks forget and networks partition.

> **Status: planning complete, build not started.** Every `TBD (Mn)` below is filled in by that milestone. Until then the targets are in [EVAL_AND_METRICS.md](EVAL_AND_METRICS.md).

## Results

Measured on commit `TBD (M14)`. Raw output for every number is in [`results/`](results/). Rows in italics are interim results from earlier milestones, each with its own commit in its results file ([M5](results/m5-kv.md), [M6](results/m6-headline.md), [M10](results/m10-headline.md), [M12](results/m12-chaos.md)).

### Correctness under faults

| Tier | Runs | Operations checked | Faults injected | Linearizability violations | Inconclusive | Stuck |
|---|---|---|---|---|---|---|
| Deterministic simulation, 3 and 5 nodes | TBD (M10) of 10,000 | TBD | TBD | TBD | TBD | TBD |
| *So far (M10): simulation, full stack on the LSM engine* | *10,000 valid of 10,000* | *16,588,601* | *313,567* | *0* | *0* | *0* |
| *Earlier (M6): simulation, in-memory state machine (one run under the validity bar)* | *9,999 valid of 10,000* | *16,523,419* | *313,566* | *0* | *0* | *0* |
| Real processes, `kill -9`, pauses, partitions | TBD (M14) of 100 | TBD | TBD | TBD | TBD | TBD |
| *So far (M12): real processes, `kill -9`, pauses, partitions* | *100 of 100* | *2,516,306* | *891* | *0* | *0* | *0* |

**Would the harness notice a bug?** All 15 planted bugs are caught. On the full stack, random simulator seeds catch 13 of them, including a stale read from a deposed leader, a double-applied retry, a condition checked too early, the Raft paper's Figure 8 commit bug and a missing directory fsync in the storage engine. The other two (a resurrected tombstone, a WAL that trusts bad checksums) are caught only by the storage engine's own tests. Full tables: [full stack](results/full-stack-planted-bugs.md), [storage](results/storage-planted-bugs.md).

### Performance

Rig: `TBD (M13)`. fsync p50 / p99 on this disk: `TBD`. Workload: conditional debit, 1 KB items, 1 ms injected round trip between nodes.

| | 3 nodes | 5 nodes |
|---|---|---|
| Peak conditional writes/s | TBD (M13) | TBD (M13) |
| p99 write latency at 50% of peak | TBD (M13) | TBD (M13) |
| p99 linearizable read latency at 50% of peak | TBD (M13) | TBD (M13) |

| Failover after `kill -9` of the leader (200 trials) | p50 | p99 |
|---|---|---|
| Time to the next successful write | TBD (M13) | TBD (M13) |

### What these numbers do and do not show

- "0 violations found in N runs" is evidence, not a proof. Random testing finds bugs. It cannot show there are none.
- The simulation covers everything except sockets, timers and goroutines. The real-process runs cover those, with far fewer runs.
- `kill -9` does not lose data the kernel already accepted, so missing-fsync bugs are only tested in simulation, on a filesystem that forgets everything not synced.
- All nodes ran on one machine. Network delay was injected, not real.

Full list: [TEST_SPEC.md section 7](TEST_SPEC.md#7-what-these-tests-do-not-show).

### Check it yourself

```bash
git clone https://github.com/jsm05/quorum && cd quorum
make test                      # unit and model tests, about a minute
make sim SEEDS=1-200           # 200 seeded fault runs, about two minutes
make bugs BUG=B01              # turn on a planted bug and watch it get caught
make sim-replay SEED=<seed>    # replay any run exactly
```

No `make`? Each target is one `go` command, listed in [Setup](#setup).

## 90-second demo

`TBD (M14)`: recording goes here. The script:

1. Start three nodes. `quorumctl status` shows one leader.
2. Create an account with a balance of 100. Fire two debits of 80 at the same time. One succeeds, the other gets `ConditionalCheckFailed`. The balance is 20, not -60.
3. Start a steady stream of writes. `kill -9` the leader. Writes resume on a new leader (target: under a second).
4. Show a write that timed out during the failover being retried with the same idempotency key and returning its original result, applied once.
5. Run 200 simulated fault schedules: 0 violations.
6. Turn on planted bug B01 (leader reads without confirming it is still leader). The checker finds a stale read within seconds and opens the visualisation of the exact history that is not linearizable.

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

## Architecture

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
2. The leader appends it to its log, fsyncs, and replicates to followers.
3. Once a majority has it on disk, it is committed.
4. Every node applies it in log order: check the session table for a duplicate, evaluate the condition against the current item, write the result.
5. The leader replies. If the reply is lost, the client retries the same `(session, seq)` and gets the stored result.

More: [DESIGN.md](DESIGN.md).

## Bugs the harness caught in my own code

`TBD (M14)`: taken from [`docs/FAILURE_LOG.md`](docs/FAILURE_LOG.md).

| Milestone | Seed | Symptom | Root cause | Fix |
|---|---|---|---|---|
| | | | | |

## Decisions worth arguing about

| Decision | Short reason |
|---|---|
| Deterministic simulation instead of threads and real time | Failures replay from a seed, and thousands of runs take minutes |
| Checker built before the system | A test that has never failed has not been tested |
| ReadIndex instead of leader leases | No dependence on clocks |
| Conditions evaluated at apply time on every replica | Evaluating earlier is a check-then-write race inside the database |
| Sessions in the replicated state | Exactly-once has to survive a leader change |
| Start with two fsyncs per write, then remove one and re-verify | Obviously correct first, fast second, with numbers for both |

All sixteen, with alternatives: [DESIGN.md section 11](DESIGN.md#11-key-decisions-and-tradeoffs).

## Would I run this in production? No.

A small team should use DynamoDB. With measured throughput and current prices: `TBD (M14)`. The short version from the planning estimate is that the servers are cheap and the people are not, and a single Raft group never reaches the scale where running your own would pay off.

The full list of what I would never build myself, and the cost model: [DESIGN.md section 12](DESIGN.md#12-what-i-would-never-build-in-production-and-why).

## Setup

Planned interface. Commands are confirmed and corrected as each milestone lands.

**Requirements:** Go 1.24 or newer. Linux or macOS for the real-process fault tests (Windows: use WSL2). No other dependencies, the one library is vendored.

**Build and test**

```bash
go build ./...
go test -race ./...                                       # make test
go run ./cmd/quorum-sim --profile headline --seeds 1-200  # make sim SEEDS=1-200
```

**Run a local cluster**

```bash
make cluster          # starts 3 nodes on localhost:7001-7003, data in ./data
go run ./cmd/quorumctl status
```

**Use it**

```bash
quorumctl put    --key acct#1 --item '{"balance": 100}' --if 'attribute_not_exists(balance)'
quorumctl update --key acct#1 --add balance=-80 --if 'balance >= 80'
quorumctl get    --key acct#1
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
make sim SEEDS=1-2000        # Tier 1: deterministic simulation
make chaos RUNS=20           # Tier 2: real processes
make bugs                    # every planted bug must be caught
make headline                # the full run behind the numbers above
```

**Benchmarks**

```bash
go run ./cmd/quorum-bench rig        # record the machine and run the fsync probe
make bench                           # throughput, latency, failover
```

## Repo map

```
cmd/            quorumd, quorumctl, quorum-sim, quorum-chaos, quorum-bench
client/         Go client library
internal/
  raft/         Raft core, a pure state machine
  wal/          segmented, checksummed log
  kv/           items, conditions, sessions, state machine
  lsm/          storage engine
  node/         single-threaded driver that wires the above together
  server/       HTTP API, TCP transport, event loop
  sim/          simulator, faulty network, nemesis
  check/        history, linearizability model, invariants
  vfs/          filesystem interface, including the one that forgets
  bugs/         planted bugs, compiled only with a build tag
docs/           progress, decisions, failure log, interview notes
results/        raw output behind every number in this file
```

## Docs

| File | What is in it |
|---|---|
| [DESIGN.md](DESIGN.md) | Who it is for, SLOs, architecture, tradeoffs, cost model, what I would never build in production |
| [MILESTONES.md](MILESTONES.md) | Build plan, one milestone per session, with done criteria |
| [TEST_SPEC.md](TEST_SPEC.md) | Invariants, fault catalog, planted bugs, tests per milestone |
| [EVAL_AND_METRICS.md](EVAL_AND_METRICS.md) | Exactly how each headline number is measured, and my predictions |
| [RISKS.md](RISKS.md) | What can go wrong and what I do about it |

## Why I built this

At my fintech internship I fixed a race by collapsing a two-step update into one conditional DynamoDB write. It worked because DynamoDB promises that a conditional write on one item is atomic and linearizable. I wanted to know what it takes to keep that promise, so I built the part underneath it and then spent most of the effort trying to break it.

`TBD (M14)`: two more sentences in my own words.

## Limitations

- One Raft group. No sharding, so one leader's disk and CPU are the ceiling.
- Fixed membership. Nodes cannot be added or removed at runtime.
- Single-item operations only. No transactions, no queries, no indexes.
- No authentication, no TLS, no backups.
- Crash faults only. A disk that corrupts synced data is detected by checksum and the node stops. It is not repaired.
- Tested on one machine. No real multi-zone network.

## References

- Ongaro and Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf), and Ongaro's PhD thesis
- Elhemali et al., Amazon DynamoDB: A Scalable, Predictably Performant, and Fully Managed NoSQL Database Service (USENIX ATC 2022)
- Athalye, [Porcupine](https://github.com/anishathalye/porcupine)
- Kingsbury, [Jepsen](https://jepsen.io)
- MIT 6.5840 Distributed Systems
