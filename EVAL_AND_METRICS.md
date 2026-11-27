# Quorum evaluation and metrics

The headline numbers, what each one means, and exactly how it is measured. Tests are in [TEST_SPEC.md](TEST_SPEC.md). No number here is measured yet. Section 8 holds my predictions so they can be compared with results later.

## 1. Rules for every number

1. **One commit per claim.** Every reported number names the commit it was measured on. Run counts are never added up across commits.
2. **Seeds are fixed in advance.** The headline range is seeds 1 to 10,000. If a seed fails, I fix the bug and rerun the whole range on the new commit. I do not swap in different seeds to get a clean result.
3. **Raw results are committed** under `results/`, and every README number links to its file.
4. **Every performance number names its rig** (section 5.1).
5. **Failures, unknowns and invalid runs are reported**, not dropped.
6. **Predictions are written before measuring** (section 8) and kept next to the results, including the ones that were wrong.
7. **Performance numbers are medians of at least 3 repetitions**, with the minimum and maximum shown.
8. **Wording.** "0 violations found in N runs", never "proven correct".

## 2. Headline 1: linearizability under faults

### 2.1 The claim

> On commit `<sha>`: 0 linearizability violations, 0 inconclusive checks and 0 stuck runs across 10,000 seeded simulation runs and 100 real-process chaos runs, covering about `<X>` million client operations and `<Y>` injected faults.

Always shown next to headline 2 (planted bugs caught) and the fault model.

### 2.2 Tier 1: simulation, profile `headline`

| Parameter | Value |
|---|---|
| Seeds | 1 to 10,000 |
| Stack | Raft core, node driver, KV state machine, LSM on CrashFS (full stack from M10. Before M10 the same profile runs on the in-memory state machine and is labelled as such.) |
| Fault profile for seed `s` | `s mod 10`: 0 to 6 `mixed`, 7 `crash-heavy`, 8 `partition-heavy`, 9 `snapshot-heavy` |
| Cluster size for seed `s` | `(s div 10) mod 5`: 0 to 2 gives 3 nodes, 3 and 4 give 5 nodes (60% / 40%) |
| Duration | 60 virtual seconds of faults, then heal and up to 15 virtual seconds of quiesce |
| Clients | 8, each with think time uniform in 0 to 400 virtual ms |
| Keys | 5, skewed (one key gets half the traffic) |
| Operation mix | TEST_SPEC section 4 |
| Network baseline | Per-message delay uniform in 1 to 10 virtual ms |
| Engine settings | 64 KB memtable, snapshot threshold 500 (`snapshot-heavy`: 4 KB and 50) |
| Checker timeout | 60 s per key |

Expected size: about 1,500 to 2,000 operations per run, so roughly 15 to 20 million operations in total.

### 2.3 Tier 2: real processes

| Parameter | Value |
|---|---|
| Runs | 100. Runs 1 to 70 use 3 nodes, 71 to 100 use 5. |
| Duration | 30 s of faults, then heal and 15 s of quiesce |
| Processes | Real `quorumd` binaries, real files in temp directories, real TCP through the fault proxy |
| Clients | 8 sessions through the real client library, capped at about 100 operations/s in total |
| Faults | Every 2 to 6 s, one of: SIGKILL then restart after 1 to 5 s, a partition (F4 to F7) for 2 to 8 s, 50 to 500 ms delay on random links, SIGSTOP for 1 to 6 s |
| Fault schedule | Generated from the run number, so the schedule is repeatable even though execution is not deterministic |

Expected size: about 3,000 operations per run, about 300,000 in total.

### 2.4 Verdicts

| Verdict | Meaning | Counts toward N? |
|---|---|---|
| `Ok` | Porcupine found a valid linearization, all invariants held, liveness checks passed | Yes |
| `Illegal` | Linearizability violation or invariant violation | It is a failure. Headline is not claimed. |
| `Unknown` | Checker hit its time limit | It is a failure of the evaluation. Reported. |
| `Stuck` | A liveness check failed after the final heal | Reported and investigated as a bug. |
| `Invalid` | The run did not meet the validity bar in 2.5 | No. Reported as a count. |
| `HarnessError` | The harness itself broke (port clash, disk full) | No. Reported as a count. Rerun allowed for this verdict only. |

The headline needs `Illegal = 0`, `Unknown = 0`, `Stuck = 0`, and `Invalid + HarnessError` under 1% of runs.

### 2.5 Run validity (so that zero is not vacuous)

A system that does nothing is trivially linearizable. A run only counts if:

- at least one fault was injected, and
- at least 500 operations finished with a definite outcome (Tier 1) or 1,000 (Tier 2).

The summary also reports, across all runs: operation counts by type, the share of conditional writes that succeeded and failed, fault counts by type, leader changes, snapshots taken, InstallSnapshot transfers, flushes and compactions. If any of those is near zero, the run set did not exercise that path and the README says so.

### 2.6 Commands and output

```bash
# Tier 1 in chunks (each chunk fits the 10-minute command limit in the chat workspace)
quorum-sim --profile headline --seeds 1-2000     --out results/tier1-$(git rev-parse --short HEAD).jsonl
quorum-sim --profile headline --seeds 2001-4000  --out results/tier1-$(git rev-parse --short HEAD).jsonl --append
# ... up to 10000

# Tier 2
quorum-chaos --runs 1-100 --out results/tier2-$(git rev-parse --short HEAD).jsonl

# Summary table for the README
quorum-sim summarize results/tier1-*.jsonl results/tier2-*.jsonl > results/headline-$(git rev-parse --short HEAD).md

# Replay one seed with a full trace
quorum-sim --profile headline --replay 48213 --trace out/48213.trace
```

`make headline` wraps all of the above. The full run also exists as a manually triggered GitHub Actions workflow that uploads the results as an artifact.

One JSON line per run:

```json
{"tier":1,"seed":48213,"profile":"mixed","nodes":3,"verdict":"Ok",
 "ops_total":1832,"ops_definite":1820,"ops_unknown":12,
 "faults":{"F1":9,"F4":3,"F11":2},"leader_changes":7,
 "snapshots":4,"install_snapshots":1,"flushes":11,"compactions":3,
 "virtual_ms":71240,"wall_ms":143,"check_ms":21,
 "trace_hash":"9f2c...","commit":"abc1234","bugs":[]}
```

### 2.7 What the README shows

| Tier | Runs | Ops checked | Faults injected | Violations | Inconclusive | Stuck |
|---|---|---|---|---|---|---|
| Simulation (3 and 5 nodes) | 10,000 | | | | | |
| Real processes (3 and 5 nodes) | 100 | | | | | |

## 3. Headline 2: planted bugs

**Claim:** "The same harness catches 15 of 15 planted bugs."

For each bug in TEST_SPEC section 5:

1. Build with `-tags quorum_bugs` and turn on that one bug.
2. Run the `headline` profile starting at 5 different seed offsets (1, 20001, 40001, 60001, 80001), each until the first failure or 20,000 seeds.
3. Record: caught or not, which check fired first, median and maximum seeds-to-detection over the 5 offsets.

| Bug | Caught | First check to fire | Seeds to detect (median / max) | Notes |
|---|---|---|---|---|
| B01 ... B15 | | | | |

Reporting rules:

- A bug caught only by a scripted scenario (likely B04, the Figure 8 bug) is listed as "scripted only", with the random-seed budget that failed to find it.
- A bug that is not caught at all stays in the table as not caught. That is a result about the harness.
- Seeds-to-detect is the sensitivity of the harness. A bug that needs 5,000 seeds tells me 10,000 clean seeds is thinner evidence against bugs of that shape than it looks.

```bash
make bugs    # writes results/bugs-<sha>.jsonl and a summary table
```

## 4. Behaviour under faults (the product metrics)

These answer the user's question from DESIGN section 3: "if my request times out, what do I know?"

Measured in Tier 2, on the same 100 fault schedules, with three client modes:

| Mode | Client behaviour |
|---|---|
| A. Single attempt | One try, 1 s timeout. A timeout is an unknown outcome. |
| B. Retries with idempotency keys | The real client: retries `(session, seq)` until a 10 s deadline. |
| C. Retries without dedup | Same retries, with session dedup turned off (planted bug B09). |

| Metric | Definition | A | B | C |
|---|---|---|---|---|
| Unknown-outcome rate | writes ending unknown / writes attempted | | | |
| Success rate within deadline | writes ending ok or condition failed / writes attempted | | | |
| Double applications | writes applied more than once (from the canonical log) | 0 by construction | 0 expected | |
| False condition failures | conditional writes that reported failure although they were the write that succeeded | | 0 expected | |

The point of the table: B should turn most of A's unknowns into definite answers at no correctness cost, and C shows what retries cost without idempotency. Target for mode B: unknown-outcome rate at most 1% (the ambiguity SLO).

## 5. Throughput and latency

### 5.1 Rig

Decided at M13 (DESIGN open question Q1). Whatever it is, `quorum-bench rig` records and the README states: CPU model and core count, RAM, disk model and filesystem, OS and kernel, Go version, `GOMAXPROCS`, commit, and the fsync probe result.

**fsync probe.** 1,000 times: append 4 KB, fsync, time it. Report p50 and p99. Every write in Quorum waits for at least one fsync, so this number is the floor under every latency result and lets a reader compare rigs. A p50 under 50 microseconds means the disk or the VM is probably not really syncing, and results from that rig are labelled as such.

**Topology.** All nodes and the load generator run on one machine. That measures software and disk, not network. So two configurations are always reported:

| Config | Peer link |
|---|---|
| L (loopback) | No added delay |
| D (delay) | 0.5 ms added to every peer message in each direction (1 ms round trip), roughly same-region cross-AZ. Built into the transport behind `--inject-peer-delay`. |

Numbers from the chat workspace (2 shared vCPUs) are smoke tests only and are never the README numbers.

### 5.2 Workloads

| ID | Name | Description |
|---|---|---|
| W1 | Conditional debit | `UpdateItem` add -1 to `balance` if `balance >= 1`, uniform over 100,000 preloaded items of 1 KB each. 100% conditional writes. The primary workload. |
| W2 | Read / write mix | 50% `GetItem` (linearizable), 50% W1. |
| W3 | Idempotent insert | `PutItem` if `attribute_not_exists` on fresh keys, 1 KB items, after preloading 1,000,000 keys so the LSM has several levels. Every write is a lookup for a key that is absent. |

1 KB items match DynamoDB's write unit, which makes the cost comparison direct.

### 5.3 B1: peak throughput (closed loop)

- Sessions `C` in {1, 8, 32, 128, 512}. Each session sends its next request when the previous one returns.
- 20 s warm-up, 60 s measured, 3 repetitions.
- Peak = the highest median throughput over `C` with an error rate under 0.1%.
- Run for 3 and 5 nodes, configs L and D, workload W1. W2 and W3 at 3 nodes, config D.

### 5.4 B2: latency at fixed load (open loop)

Closed-loop latency hides queueing, because a slow server also slows down the load (coordinated omission). So latency is measured open loop:

- Requests arrive as a seeded Poisson process at a fixed rate: 25%, 50% and 75% of the B1 peak for that configuration.
- Latency is measured **from the scheduled arrival time**, not from when the request was actually sent.
- 20 s warm-up, 120 s measured, 3 repetitions.
- If the achieved rate is not within 1% of the target, the run is invalid.
- Report p50, p95, p99, p99.9, max.
- The SLO check uses the 50% rate.

### 5.5 Result tables

Throughput (W1):

| Nodes | Config | Peak writes/s (median, min to max) | Best `C` |
|---|---|---|---|
| 3 | L | 1,514 (1,421 to 1,630) | 512 |
| 3 | D | 1,774 (1,717 to 1,874) | 512 |
| 5 | L | 1,063 (1,007 to 1,070) | 128 |
| 5 | D | 1,211 (1,205 to 1,219) | 512 |

Latency (W1, config D, milliseconds):

| Nodes | Load | p50 | p95 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|
| 3 | 25% | 3.5 | 10 | 79 | 114 | 129 |
| 3 | 50% | 3.9 | 264 | 387 | 481 | 525 |
| 3 | 75% | 13.1 | 545 | 643 | 725 | 819 (runs invalid: under 99% of the schedule) |
| 5 | 25% | 3.9 | 33 | 81 | 173 | 205 |
| 5 | 50% | 4.6 | 569 | 766 | 831 | 925 |
| 5 | 75% | 14.8 | 872 | 987 | 1,286 | 1,513 |

Filled with workspace smoke numbers at M13 (2 shared vCPUs, shortened durations; `results/m13/performance.md`). The reference-rig run is `make bench-reference`.

**The README headline for performance** is: peak writes/s and p99 at 50% load, at 3 and 5 nodes, config D, workload W1.

### 5.6 Ablations

All at 3 nodes, config D, W1. Throughput at `C = 128`. Latency open loop at 50% of the baseline's peak.

| Variant | Change | Peak writes/s | p50 | p99 | Fault suite rerun |
|---|---|---|---|---|---|
| A0 | Baseline as built at M11: natural group commit, leader fsyncs then sends, LSM WAL on | 729 | 4.8 | 2,040 | |
| A1 | Group commit off (one entry per fsync). Shows what batching is worth. Not shipped. | 748 | 4.7 | 3,228 | not needed |
| A2 | Leader sends AppendEntries before its own fsync completes | 763 | 4.4 | 2,802 | 10,000 Ok, 15 of 15 (`afb037c`) |
| A3 | LSM WAL off in Raft mode (the Raft log is the WAL) | 869 | 4.7 | 2,638 | 10,000 Ok (9,999 valid), 15 of 15 (`0e1a7a3`) |
| A4 | Added at M13 after profiling: no hard-state fsync when only Commit moved | 1,431 | 4.1 | 1,516 | 10,000 Ok, 15 of 15 (`9ed4f12`; turned on in `73c56aa`, suite rerun after a checker fix) |
| Final | A0 + A2 + A3 (+ A4) | 1,408 | 8.4 | 1,679 | |
| A5 | Added at M13: compaction in bounded steps between loop turns | 1,389 | 8.4 | 2,114 | 10,000 Ok, 15 of 15 (`fa640cb`) |
| A6 | Added at M13: snapshot data built only when a follower needs it | 1,872 | 3.5 | 194 | 10,000 Ok, 15 of 15 (`db5d90f`) |
| Shipped | A2 + A3 + A4 + A5 + A6 | 1,944 | 3.5 | 46 | the A6 row; plus the Restore fix (`afd17d5`) |

Workspace smoke numbers, 365 writes/s open loop for every variant (50% of A0's peak). Details: `results/m13/ablations.md`, `results/m13/suites/`.

An optimisation only ships if its fault-suite cell is green on the commit that enables it.

### 5.7 Where the time goes

At the 50% rate, from server-side timers, a breakdown of one write: queue wait, leader WAL fsync, replication round trip, apply (including the conditional read), response. Reported for p50 and for requests above p99. Plus a CPU profile of the leader at peak with the top five functions.

## 6. Failover time

**Definition.** `failover time = t_first_success - t_kill`, where `t_kill` is when the harness sends SIGKILL to the leader and `t_first_success` is when the first write **sent after** `t_kill` returns success. Both come from the harness's monotonic clock.

**Method.**

- 3 nodes, config D. Background load: 500 writes/s open loop from 16 sessions through the real client, so the measurement resolution is about 2 ms.
- 200 trials. Each trial: wait until all nodes are caught up, wait a random 0 to 1 s (so the kill lands at a random point between heartbeats), kill the leader, measure, restart it, wait for catch-up.
- Also recorded: the unavailability window (last success before the kill to first success after), and whether the election needed more than one term.

**Breakdown** from node logs (same machine, so the clocks are comparable):

| Phase | From | To |
|---|---|---|
| Detect | kill | first PreVote sent |
| Elect | first PreVote | a leader is elected |
| Commit | elected | its no-op commits |
| Client | no-op commits | first client success |

**Result table:**

| | p50 | p95 | p99 | max | Split votes |
|---|---|---|---|---|---|
| Failover time (ms) | 603 | 990 | 1,067 | 1,085 | 0 of 200 |
| Detect / Elect / Commit / Client (p50 each) | 451 / 63 / 3 / 24 | | | | |

Workspace smoke numbers, `results/m13/failover.json`, `results/m13/performance.md`.

**If time allows:** repeat with election timeout ranges of 150 to 300 ms and 1,000 to 2,000 ms, 50 trials each, and count spurious elections in a 10-minute run with 0 to 100 ms of delay jitter. That gives the tradeoff curve between failover speed and false elections.

## 7. Storage engine metrics

Engine-only unless noted. Same rig rules.

| Metric | Definition | How | Result (M13, workspace) |
|---|---|---|---|
| Bloom false positive rate | false positives / lookups of absent keys | 1,000,000 keys in, 1,000,000 absent keys probed (TEST_SPEC T8.5) | 0.825% (M8) |
| Bloom benefit | data blocks read per W3 write, filters on vs off | Counter in the read path | 0.037 vs 4.54 blocks per absent-key lookup (engine benchmark, 1,000,000 keys; the W3 suite does not count block reads) |
| Write amplification | bytes written to SSTables and WAL / bytes of user keys and values | W1 for 10 minutes after preload | 4.75 |
| Space amplification | bytes on disk / bytes of live user data | After the same run | 1.26 |
| Point read latency | p50 and p99 for present and absent keys at 1,000,000 keys | Micro-benchmark | present 5 / 48 µs, absent under 1 / 7 µs |
| Longest write stall | Longest time a write waited on flush or compaction | During W1 | none observed with step compaction; longest leader loop turn 145 ms |
| Recovery time | Process start to ready to serve, with 1 GB of state | Kill, restart, time it | M15, 1.1 GB: 0.46 s for a follower that was caught up when killed, 35 s for one that was already behind and needed a snapshot (M13: 0.08 s with 102 MB) |
| Snapshot transfer time | InstallSnapshot of 1 GB to an empty follower | Through real transport | M15: 39 s for 1.1 GB and 4.0 s for 100 MB, to a follower that missed 30,000 writes (M13: 66 s for 100 MB; 1 GB not reachable). An empty follower is outside Raft's fault model |

Details: `results/m13/performance.md`, `results/m15/README.md`.

## 8. Predictions (written 17 Nov 2026, before any code)

Rig assumed: 8 vCPU cloud VM with local NVMe. "Off by" gets filled in at M13 and stays in the repo.

| Metric | Prediction | Why I think so | Result | Off by |
|---|---|---|---|---|
| Peak W1, 3 nodes, L | 12,000 writes/s | One fsync of about 0.5 ms can carry a batch of 100+, so the bound is CPU in JSON and HTTP | 1,514 (workspace) | −87%. Wrong rig (2 shared vCPUs, not 8) and wrong model: the bound is CPU across all three nodes and the load generator, not the leader's JSON |
| Peak W1, 3 nodes, D | 11,000 writes/s | Delay adds latency, batching absorbs most of it | 1,774 (workspace) | −84%. Same reasons. Also wrong in direction: D beat L, because the delay makes batches bigger and CPU is the limit |
| Peak W1, 5 nodes, D | 8,500 writes/s | Leader sends to 4 followers instead of 2 | 1,211 (workspace) | −86%. The 3-to-5 drop was −32%, against −23% predicted |
| p99 at 50%, 3 nodes, D | 12 ms | 1 ms round trip + 2 fsyncs + queueing | 387 ms (workspace) | 32x. p50 was 3.9 ms, close to the model; the tail is commit wait not explained by fsync or loop turns (results/m13/performance.md) |
| p99 at 50%, 5 nodes, D | 15 ms | Waits for the second-fastest of four | 766 ms (workspace) | 51x. Same tail |
| p99.9 at 50%, 3 nodes, D | 40 ms | Garbage collection and compaction stalls | 481 ms (workspace) | 12x |
| Failover p50 | 0.5 s | About 375 ms until the first timer fires, plus election, plus one client backoff | 603 ms | +21%. Detect alone was 451 ms at p50 (timer 300 to 590 ms after the last heartbeat, not counted from the kill) |
| Failover p99 | 1.3 s | Timer near 590 ms plus a long backoff | 1,067 ms | −18%. The tail is PreVote waiting for the second follower's timer (up to 718 ms), not client backoff (p99 160 ms) |
| A1, group commit off | Peak falls to about 1,000 writes/s | One fsync per write | 748 vs 729 at A0; 1,550 vs 1,724 on the shipped config | Missed. Batching was not the limit: fsync is 0.2 to 0.4 ms here and the leader was CPU-bound. −10% on the shipped config |
| A2, send before fsync | p50 down 20%, peak up 5% | Disk and network overlap instead of adding | p50 4.8 to 4.4 ms (−8%), peak 729 to 763 (+5%) | Peak right, p50 half the predicted gain: the fsync it overlaps is only 0.24 ms |
| A3, LSM WAL off | Peak up 30%, p99 down 15% | One fsync per batch instead of two | Peak 729 to 869 (+19%), p99 2,040 to 2,638 ms (+29%) | Peak 11 points short; p99 wrong direction, but at A0 the tail was loop stalls (A5, A6 fixed those), so A3's p99 is noise on top of them |
| Bloom false positive rate | 0.9% | Theory says 0.82% | 0.825% (M8) | −0.075 points; theory said 0.82% |
| Write amplification | 10 | Leveled, 10x per level, about 3 levels at this size | 4.75 (W1, M13); 8.73 (M9 engine benchmark) | Half. Most W1 writes overwrite the same 100,000 keys, so compaction drops old versions early |
| Space amplification | 1.3 | | 1.26 | Close |
| Simulation speed | 150 ms median per run, 10,000 seeds in about 15 minutes on 2 cores | | 214 to 227 ms median (full stack on LSM); 10,000 seeds in about 25 minutes on 2 cores, sharing them with the planted-bug test | +45% per run. The LSM engine under every node costs more than the planning estimate assumed |
| Seeds to detect, typical planted bug | Under 50 | Most are hit by any crash or partition | Seed 1 for 6 of the 11 caught by random seeds; then 4, 14, 44, 82 and 937 | Right for 9 of 11; B08 (82) and B12 (937) took longer |
| Seeds to detect, B04 | Over 1,000, or scripted only | Needs a specific interleaving | Seed 1,644 at M10; scripted only since A6 | Right |
| Unknown-outcome rate, mode A | 5% | | Not measured | The single-attempt client mode was not built (EVAL 4) |
| Unknown-outcome rate, mode B | 0.3% | Only writes that outlast the 10 s deadline | 0% (0 of 2,516,306 operations, M12) | Better than predicted: no fault in the campaign outlasted the deadline |
| Peak W1 in the chat workspace | 2,500 writes/s | 2 shared vCPUs, smoke test only | 1,774 (729 before the optimisations) | −29% |

## 9. Cost model inputs

The formulas and a worked example with assumed values are in DESIGN 12.1. At M14 they are recomputed from:

| Input | Source |
|---|---|
| Sustainable writes/s | 50% of the Final peak from 5.6, for 3 and 5 nodes |
| Bytes replicated per write | Transport metric: bytes sent to peers / committed writes |
| Instance, volume and cross-AZ transfer prices | Looked up on the day, with link and date recorded |
| DynamoDB on-demand and provisioned prices | Looked up on the day, with link and date recorded. As of Nov 2026 for us-east-1: $0.625 per million write request units on demand, $0.00065 per WCU-hour provisioned. |
| People cost | Stated assumption (a fraction of one engineer), with a sensitivity row |

Outputs: cost per million writes at 100, 1,000 and 5,000 writes/s for 3 and 5 nodes, the break-even rate against on-demand and provisioned DynamoDB with and without people cost, and one sentence on what the numbers say.

## 10. Reproducibility checklist

Before any number goes into the README:

- [ ] Measured on a tagged commit, and the commit is named.
- [ ] Raw output is in `results/` and linked.
- [ ] The exact command is in the README or in this file.
- [ ] For performance: rig and fsync probe recorded, 3 repetitions, min and max shown.
- [ ] For the headline: `Illegal`, `Unknown`, `Stuck`, `Invalid` and `HarnessError` counts all shown.
- [ ] The prediction row is filled in.
- [ ] Limits of the claim are stated next to it (TEST_SPEC section 7).
