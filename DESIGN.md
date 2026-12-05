# Quorum design doc

| | |
|---|---|
| Author | Jashan Singh Mehta |
| Status | Built (v1.1.0). Section 14 lists where the build differs from this plan |
| Last updated | 27 Nov 2026 |
| Related | [MILESTONES.md](MILESTONES.md), [TEST_SPEC.md](TEST_SPEC.md), [EVAL_AND_METRICS.md](EVAL_AND_METRICS.md), [RISKS.md](RISKS.md) |

This is written like an internal design doc: the product case first, then the system. It is a learning project, and section 12 says plainly which parts I would never run in production.

## 1. Summary

Quorum is one DynamoDB partition, built from scratch in Go: a replicated key-value store that gives linearizable reads and conditional writes on single items.

- **Replication**: Raft (leader election, log replication, snapshots), written from scratch as a pure state machine.
- **Storage**: an LSM engine (WAL, memtable, SSTables, bloom filters, leveled compaction), written from scratch.
- **API**: DynamoDB-style `PutItem`, `GetItem`, `UpdateItem`, `DeleteItem` with condition expressions, over HTTP/JSON.
- **Client**: retries with backoff, leader discovery, and idempotency keys so a retried write is applied exactly once and returns the original result.
- **Evidence of correctness (the core of the project)**: a deterministic fault-injection simulator plus a real-process chaos harness, both checked by a linearizability checker (Porcupine). The headline is `0 violations across N randomized fault runs`, reported next to `K of K planted bugs caught by the same harness`, so the zero means something.

What it is not: sharded, multi-region, transactional across items, or secure. See non-goals (4.2).

## 2. Background and origin

At a previous internship I fixed a race in an event-driven flow that marked a multi-step upload as complete. The handler wrote "this was the last document" and "upload is complete" in two steps, so concurrent or retried events could interleave and leave the record in a state no single request intended. The fix was to collapse both changes into one conditional `UpdateItem`, with a race-safe fallback. A transaction was not an option because both changes touched the same item, and DynamoDB transactions cannot operate on the same item twice.

> TODO (Jashan): rewrite this paragraph in my own words and check how much detail I am allowed to share publicly.

That fix worked because DynamoDB gives one specific guarantee: a conditional write on a single item is atomic and linearizable. I used that guarantee without knowing what it costs to provide. Quorum is me building the thing underneath, so I can explain every step between "client sends a conditional write" and "it is safe to tell the client yes".

It also exposed a real product gap. If a conditional write times out and the SDK retries it, the retry can fail the condition because the first attempt actually succeeded. The caller sees `ConditionalCheckFailed` for its own successful write and cannot tell "someone else won" from "I won earlier". DynamoDB only offers idempotency tokens on `TransactWriteItems`, which bills two write units per KB instead of one. Quorum makes idempotency keys first class on every single-item write.

## 3. Target user and problem

**Target user.** A backend engineer on a small fintech team (3 to 10 engineers) who owns money-adjacent flows: payment webhooks, KYC or onboarding state machines, balances, idempotency records. They are not a distributed systems specialist and should not need to be.

**Jobs to be done.**

1. "Change this record only if it is still in the state I read." (no lost updates, no double spend)
2. "If my request times out, let me retry safely and find out what actually happened." (no ambiguous outcomes)
3. "Keep working when one machine dies, and never lose a write you acknowledged."

**Problems today.**

| Problem | What it looks like in practice |
|---|---|
| Check-then-write races | Read balance, check in app code, write new balance. Two requests interleave and both succeed. |
| Ambiguous timeouts | Write times out. Did it apply? Retrying a conditional write can return a false failure. |
| Multi-step updates on one item | Two writes that should be one. A crash or a concurrent request lands between them. |

**Honest positioning.** For this user, DynamoDB is the right answer and section 12 says so. Quorum is written from the point of view of the storage team that has to deliver the guarantee, to understand what the user is actually buying. The one real product delta is idempotency keys on single-item conditional writes.

## 4. Goals and non-goals

### 4.1 Goals

- G1. Linearizable single-item reads and writes, including conditional writes evaluated atomically.
- G2. Exactly-once application of retried writes, with the original result returned to the retry.
- G3. No acknowledged write is lost with up to `f` crashed nodes out of `2f+1`, even when a crash loses data that was not fsynced.
- G4. Automatic failover within the SLO in 5.2.
- G5. Evidence for G1 to G3 that a skeptical reader can reproduce from a seed.
- G6. Readable Go. A reader new to Go should be able to follow the Raft core top to bottom.

### 4.2 Non-goals (v1)

| Non-goal | Why | What it would take |
|---|---|---|
| Sharding / multiple Raft groups | Biggest scope multiplier. One group is enough to prove the consistency story. | Range or hash partitioning, a placement service, cross-shard routing. |
| Multi-item transactions | Needs 2PC or deterministic ordering across groups. | A transaction coordinator on top of the log. |
| Dynamic membership | Joint consensus is easy to get subtly wrong and adds nothing to the headline. | Single-server changes (Raft thesis ch. 4) plus tests. |
| Multi-region | Changes the latency and availability model completely. | Witness replicas, leader placement, follower reads. |
| Sort keys, Query, Scan, secondary indexes | API surface, not consistency. The LSM is ordered, so a prefix scan is a stretch goal. | Composite key encoding and iterators through the API. |
| Auth, TLS, multi-tenancy, quotas | Out of scope for a correctness project. | Standard, but large. |
| Byzantine faults, disk bit rot repair | Fault model is crash-recovery. Corruption is detected (CRC) and the node stops. | Protocol-aware recovery (Alagappan et al., FAST 2018). |
| Eventually consistent reads | Would need a second, weaker checker model. | Follower reads with bounded staleness. |

## 5. Success metrics and SLOs

### 5.1 Project metrics (what the README leads with)

| Metric | Target | Defined in |
|---|---|---|
| Linearizability violations | 0 across 10,000 simulated fault runs and 100 real-process chaos runs, on one commit | EVAL 2 |
| Checker timeouts ("unknown") | 0, reported even if not 0 | EVAL 2.4 |
| Planted bugs caught | 15 of 15 | EVAL 3 |
| Peak write throughput | at least 10,000 writes/s (3 nodes), at least 8,000 (5 nodes), 1 KB items, reference rig | EVAL 5 |
| p99 write latency at 50% of peak | at most 20 ms (3 nodes), at most 25 ms (5 nodes), with 1 ms injected RTT | EVAL 5 |
| Failover time | p50 at most 1.0 s, p99 at most 2.0 s | EVAL 6 |

Targets are set before measuring. EVAL 8 keeps the predictions next to the results, including the ones I get wrong.

### 5.2 Service SLOs (if this were an internal service)

Assumes a single region, 3 nodes in 3 availability zones, static membership.

| SLO | Objective | SLI |
|---|---|---|
| Correctness | No linearizability violation, ever. This is an invariant, not a budget. | Continuous checker runs in CI. |
| Durability | RPO = 0 for acknowledged writes with up to `f` node losses. | Durability invariant in every fault run (TEST_SPEC INV-7). |
| Availability | 99.95% of write requests succeed within their deadline in any 30-day window, while a majority is reachable. | `successful_writes / total_writes` at the client. |
| Write latency | p99 at most 20 ms at up to 50% of peak load. | Server-side histogram, cross-checked by the open-loop client. |
| Read latency | p99 at most 10 ms for linearizable reads at up to 50% of peak. | Same. |
| Failover (RTO) | p99 at most 2 s from leader loss to the next successful write. | Chaos harness measurement (EVAL 6). |
| Ambiguity | Under faults, at most 1% of writes end with an unknown outcome when a majority is reachable by the end of the client deadline. | `unknown_outcomes / total_writes` in chaos runs. |

**Error budget arithmetic.** 99.95% of a 730-hour month leaves 21.9 minutes of unavailability. At 2 s per failover that is about 650 leader failovers per month. So failover speed is not what burns the budget. Operator mistakes, bad deploys and capacity incidents are, and those are exactly the parts a managed service takes off your hands (section 12).

**What I am not claiming.** Availability over months cannot be measured in a project like this. The availability SLO is a design target. Everything else in the table has a measurement method in EVAL_AND_METRICS.md.

## 6. Why strong consistency for money

Money systems rely on invariants that span "read, decide, write":

- A balance never goes below zero.
- A payment is applied exactly once.
- A workflow moves `pending -> approved -> paid` and never skips or repeats a step.

Each needs the decision and the write to be one atomic step against the latest state. That is a linearizable compare-and-set. Without it:

| Weaker model | Failure with money |
|---|---|
| Last-writer-wins | Two concurrent debits of 80 from a balance of 100 both read 100 and both write 20. 160 leaves an account that held 100. |
| Stale reads allowed | A payout is approved against a balance that was already spent on another replica. |
| At-least-once without idempotency | A timeout plus retry debits the customer twice. |

**What it costs.** Quorum is CP: a minority partition refuses writes and linearizable reads instead of guessing. In PACELC terms it is PC/EC: even with no partition, each write pays one fsync plus a network round trip to a majority.

**Where I would not pay for it.** Analytics events, activity feeds, caches, anything where a slightly old answer is harmless and availability matters more. The rule I use: if a wrong answer can move money or approve a person, use linearizable. Otherwise use the cheapest thing that works.

## 7. Architecture

```mermaid
flowchart TB
    client["Client library<br/>retries, backoff, sessions, idempotency"]
    subgraph node["quorumd node (3 or 5 of these)"]
        api["HTTP/JSON API"]
        shell["Runtime shell<br/>goroutines, timers, sockets"]
        driver["Node driver<br/>single-threaded, deterministic"]
        raft["Raft core<br/>pure state machine"]
        wal["Raft WAL<br/>segmented, CRC32C"]
        kv["KV state machine<br/>conditions, updates, sessions"]
        lsm["LSM engine<br/>memtable, SSTables, bloom, compaction"]
        vfs["vfs<br/>OS files or CrashFS"]
        tr["Peer transport<br/>framed TCP"]
    end
    peers["Other nodes"]
    client --> api
    api --> shell
    shell --> driver
    driver --> raft
    driver --> wal
    driver --> kv
    kv --> lsm
    wal --> vfs
    lsm --> vfs
    shell --> tr
    tr --> peers
```

### 7.1 The one structural rule: deterministic core, thin shell

Everything that can affect correctness lives in code that is single-threaded and has no hidden inputs: no wall clock, no goroutines, no randomness that is not seeded, no direct OS calls. That covers the Raft core, the node driver, the KV state machine and the LSM engine. They talk to the world only through four interfaces:

| Interface | Production implementation | Simulation implementation |
|---|---|---|
| Time | A ticker goroutine sends `Tick` events | The simulator advances a virtual clock |
| Network | Framed TCP | Seeded in-memory network that can drop, delay, duplicate, reorder, partition |
| Disk (`vfs`) | OS files | `CrashFS`: in-memory, forgets anything not fsynced when a node "crashes" |
| Randomness | Seeded per node at startup | Derived from the run seed |

The production shell (HTTP server, TCP transport, timers, one event-loop goroutine) only turns real-world events into calls on the driver. The simulator replaces the shell and drives the exact same driver code.

Why this matters:

1. **Any failure replays from a seed.** A violation found on seed 48213 is a one-line repro, forever.
2. **Fault runs are cheap.** Virtual time means a 60-second fault schedule runs in well under a second, so 10,000 runs is a coffee break and not a week.
3. **The core is easier to read.** No locks or channels inside Raft. This matters for a first Go project.

The cost: the thin shell is not covered by the simulator. The real-process chaos tier exists to cover it (section 10).

### 7.2 Package layout

```
cmd/
  quorumd/        node binary
  quorumctl/      CLI client
  quorum-sim/     run seeded simulations, replay a seed
  quorum-chaos/   real-process fault harness
  quorum-bench/   load generator and fsync probe
client/           public Go client library
internal/
  vfs/            filesystem interface, OS impl, CrashFS
  wal/            segmented, checksummed append-only log
  raft/           Raft core (pure)
  kv/             item model, conditions, updates, sessions, state machine
  lsm/            storage engine
  node/           driver: wires raft + wal + kv, single-threaded
  server/         shell: HTTP API, TCP transport, event loop
  sim/            simulator, network, nemesis, sim client
  check/          history recorder, Porcupine model, invariants
  bugs/           planted-bug switches (build tag `quorum_bugs`)
docs/             DECISIONS.md, FAILURE_LOG.md, KNOWN_ISSUES.md
results/          committed raw results for every headline number
```

Dependencies: Go standard library plus Porcupine `v1.3.1`, vendored. Nothing else. RISKS R-ENV-1 explains why this is a hard constraint and not a preference.

## 8. Components

### 8.1 Raft core (`internal/raft`)

A pure state machine in the style of etcd's raft package. The driver feeds it events and it returns work to do.

Contract sketch (shape only, not implementation):

```go
// Inputs
func (r *Raft) Tick()                    // one logical clock tick
func (r *Raft) Step(m Message)           // a message from a peer
func (r *Raft) Propose(cmd []byte) error // a client command (leader only)
func (r *Raft) ReadIndex(reqID uint64)   // ask for a linearizable read point

// Output: what the driver must do next
type Ready struct {
    HardState        *HardState // term, vote: persist before sending Messages
    Entries          []Entry    // append to WAL and fsync before sending Messages
    Messages         []Message  // send to peers
    CommittedEntries []Entry    // apply to the state machine, in order
    ReadStates       []ReadState
    Snapshot         *SnapshotMeta
}
func (r *Raft) Ready() Ready
func (r *Raft) Advance(persisted, applied uint64)
```

Features and the reason each is in scope:

| Feature | Why |
|---|---|
| Randomized election timeouts | Basic liveness. |
| PreVote (thesis 9.6) | A node that was partitioned away must not depose a healthy leader when it comes back. Partition faults hit this constantly. |
| CheckQuorum | A leader that cannot reach a majority steps down instead of holding client requests forever. |
| No-op entry on election | A new leader cannot know which old-term entries are committed until it commits something in its own term. Also required before serving reads. |
| Commit only current-term entries by counting | The Figure 8 rule. Getting this wrong loses acknowledged writes. Planted bug B04 tests that the harness would notice. |
| Fast log backtracking (conflict term hint) | Without it a follower that is far behind takes one round trip per entry. |
| Snapshots and InstallSnapshot | The log cannot grow forever, and a far-behind follower needs a way to catch up. |
| ReadIndex reads (thesis 6.4) | Linearizable reads without writing to the log and without trusting clocks. |

Persistence rule, enforced by the driver: term, vote and new log entries are fsynced before any message that depends on them is sent. A node counts itself toward a quorum only for entries it has fsynced.

Not built: membership changes, leadership transfer, lease-based reads (see 11, D8).

### 8.2 Raft WAL (`internal/wal`)

Segmented append-only log. One record format for everything:

```
| length u32 | crc32c u32 | type u8 | payload ... |
```

Record types: `Entry`, `HardState`, `SnapshotMarker`. Following etcd's design, a later `Entry` record for an index overrides earlier ones on replay, so truncating a conflicting suffix needs no in-place edits. Old segments are deleted once every entry in them is covered by durable state machine state.

Recovery rules:

- A bad or short record at the tail of the **last** segment is a torn write. Truncate there and continue.
- A bad record anywhere else is corruption. Refuse to start.
- An fsync error is fatal. Never retry an fsync and carry on.

Known limit: corruption inside the last segment that happens to look like a torn tail could drop fsynced entries. Production systems handle this with preallocated zeroed segments or protocol-aware recovery. Listed in RISKS R-COR-6.

The same package provides the LSM's own WAL and manifest log.

### 8.3 KV state machine (`internal/kv`)

**Data model.** One implicit table. An item is a key (string, up to 1 KB) plus a flat map of attributes. Attribute types: `S` (string), `N` (64-bit integer), `BOOL`. Item size limit 64 KB. Integers only, on purpose: money is stored in minor units, never floats.

**Operations.**

| Op | Semantics |
|---|---|
| `GetItem(key)` | Linearizable read. |
| `PutItem(key, item, condition?)` | Replace the whole item if the condition holds. |
| `UpdateItem(key, update, condition?)` | `Set`, `Add` (integer delta), `Remove` attributes if the condition holds. Optional `ReturnValues`. |
| `DeleteItem(key, condition?)` | Delete if the condition holds. |

**Conditions.** `attribute_exists(a)`, `attribute_not_exists(a)`, comparisons (`=`, `<>`, `<`, `<=`, `>`, `>=`) between an attribute and a literal, combined with `AND`, `OR`, `NOT`. On the wire a condition is a small JSON tree. The client and CLI can also parse a DynamoDB-style string such as `attribute_not_exists(pk) OR balance >= :amt` into that tree.

Two rules that carry the correctness story:

1. **Conditions are evaluated at apply time, on every replica, against the state at that log position.** Never at propose time on the leader. Evaluating early is the check-then-write race from section 2 moved inside the database. Planted bug B10 does exactly that.
2. **Apply is deterministic.** No clocks, no randomness, no dependence on map iteration order. Parsing happens at the edge, so the replicated log only ever carries a validated tree and replicas cannot diverge on a parser quirk.

**Sessions and exactly-once (thesis 6.3).** A client registers a session through the log. The session ID is the log index of that registration, so it is unique and identical on every replica. Each write carries `(session, seq)`. The state machine keeps, per session, the last `seq` applied and its result:

| Incoming `seq` vs last applied | Action |
|---|---|
| equal | Do not apply. Return the stored result. |
| last + 1 | Apply, store the result. |
| lower | Reject as stale. |
| session unknown | Reject with `SessionExpired`. Never apply silently. |

The session table is capped (10,000 sessions) and evicts by least recently used log index, which is deterministic. It is part of every snapshot. Forgetting that is planted bug B11.

**State machine interface.** Raft sees storage only through this, which lets an in-memory map stand in until the LSM exists:

```go
type StateMachine interface {
    Apply(entries []Entry) []Result     // atomic, deterministic
    Get(key []byte) (Item, bool)        // caller is responsible for linearizability
    DurableIndex() uint64               // state up to here survives a crash
    Checkpoint() (uint64, error)        // make everything applied durable
    Snapshot() (SnapshotReader, error)  // consistent stream at one applied index
    Restore(SnapshotReader) error       // replace state atomically
}
```

### 8.4 LSM engine (`internal/lsm`)

A LevelDB-shaped engine, kept small.

| Part | Design | Default |
|---|---|---|
| WAL | `internal/wal`, one file per memtable | fsync per batch |
| Memtable | Skip list, single writer, ordered iteration | 4 MB |
| SSTable | 4 KB data blocks, index block, one bloom filter per table, footer with magic and version. CRC32C per block. No prefix compression in v1. | |
| Bloom filter | 10 bits per key, 7 probes, double hashing from one FNV-1a 64-bit hash. Expected false positive rate 0.82%. | |
| Manifest | Append-only log of version edits. `CURRENT` file points at the live manifest, replaced by write-temp, fsync, rename, fsync directory. | |
| Compaction | Leveled. L0 files may overlap, L1 and below do not. One compaction at a time. | L0 trigger 4 files, 10x per level |
| Internal keys | `(user key ascending, sequence descending, kind)`. Sequence numbers give consistent snapshots. | |
| Tombstones | Dropped only at the bottom level and only when no live snapshot can see the older value. | |
| Reads | Memtable, immutable memtable, L0 newest first, then one file per level. Bloom check before any block read. | |
| Background work | Explicit `MaintenanceStep()`. The production shell calls it from a goroutine. The simulator calls it inline so runs stay deterministic. | |

Key layout inside the engine, so that one write batch updates everything an entry touches:

```
0x00 meta/      applied index and term
0x01 sess/<id>  session records
0x02 data/<key> user items
```

Applying a batch of committed entries is one atomic LSM write batch: item changes, session updates and the new applied index together. After a crash the engine reports its applied index and Raft replays from the next entry, so every entry is applied exactly once.

**The LSM is the snapshot.** There is no separate snapshot file. The log can be truncated up to the engine's durable applied index. For a follower that is too far behind, the leader pins a sequence number, streams every key in chunks, and the follower builds a fresh engine directory, fsyncs it, then switches a pointer file atomically.

Why bloom filters matter here specifically: the idempotent-insert pattern (`PutItem` with `attribute_not_exists`) is a lookup for a key that is usually absent. Without a filter that is a disk read in every level. EVAL 7 measures this.

### 8.5 Node driver and runtime (`internal/node`, `internal/server`)

The driver owns one loop:

1. Take the next event (tick, peer message, client request, maintenance).
2. Feed it to the Raft core.
3. Take `Ready`: persist and fsync, then send messages, then apply committed entries, then answer waiting clients and reads.

The production shell runs that loop on one goroutine fed by channels. HTTP handlers run on their own goroutines, hand a request to the loop and wait for the reply.

**Persistence completion is an event.** The driver starts a write-and-fsync and learns that it finished through a `PersistDone` event. In the baseline shell that happens inline. In the simulator an fsync takes virtual time, so a crash can land between the write and the sync, and a slow leader disk is a testable case. It also means the M13 optimisation "send before my own fsync finishes" is a small change and not a rewrite.

**Group commit falls out of this design.** While the loop is blocked in fsync, new requests queue up. The next iteration takes all of them as one batch with one fsync. No special batching code.

**Backpressure.** The proposal queue is bounded (4,096). When full, the node answers `Throttled` instead of buffering without limit.

**Observability.** `/status` (role, term, commit and applied index, leader) and `/metrics` in Prometheus text format, hand-written, including latency histograms. Logging through `log/slog`.

### 8.6 Client library (`client/`)

Protocol, which the simulator's client also follows:

1. Open a session (`RegisterSession` goes through the log).
2. For each write, attach `(session, seq)`. One outstanding write per session. A pool of sessions gives concurrency.
3. Send to the believed leader. On `NotLeader` follow the hint. On timeout or connection error try the next node.
4. Retry the same `(session, seq)` with exponential backoff and full jitter (20 ms base, 1 s cap) until the overall deadline (default 10 s).
5. If the deadline passes, return `ErrUnknownOutcome` and discard the session. The write may or may not have applied. The client never pretends otherwise.

Step 5 is what makes the ambiguity SLO measurable. Idempotent retries turn most timeouts into definite answers, and the rest are reported honestly.

### 8.7 Default configuration

| Parameter | Default | Note |
|---|---|---|
| Tick | 10 ms | |
| Heartbeat | 5 ticks (50 ms) | |
| Election timeout | random in 30 to 59 ticks (300 to 590 ms) | Tradeoff: lower means faster failover and more false elections. |
| Max entries per AppendEntries | 256 or 1 MB | |
| Snapshot threshold | 10,000 entries | Tests use tiny values to force snapshots. |
| Trailing entries kept | 1,000 | Lets a slightly slow follower catch up without a snapshot. |
| Proposal queue | 4,096 | |
| Client attempt timeout / deadline | 1 s / 10 s | |
| Leader sends AppendEntries before its own fsync (A2) | on | M13; DECISIONS |
| Engine WAL (A3) | off: the Raft log is the only WAL, checkpoints flush the memtable | M13 |
| Persist a hard state that only moved Commit (A4) | no | M13: Commit is volatile in Raft |
| Compaction (A5) | 64 KiB steps between loop turns; whole compaction only on an L0 stall | M13 |
| Snapshot data (A6) | built when a follower needs it, not when the log is cut | M13 |

## 9. Data flow

### 9.1 Conditional write, happy path

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant A as Follower A
    participant B as Follower B
    C->>L: UpdateItem with session, seq, condition
    L->>L: append entry to WAL and fsync
    L->>A: AppendEntries
    L->>B: AppendEntries
    A->>A: append and fsync
    A-->>L: ack
    L->>L: majority reached, advance commit index
    L->>L: apply, check session table, evaluate condition, write batch
    L-->>C: result
    B-->>L: ack arrives later
```

Latency of one write is roughly `max(leader fsync, round trip to the fastest follower + its fsync) + apply`.

### 9.2 Linearizable read (ReadIndex)

1. The leader has committed at least one entry in its current term. If not, the read waits.
2. It records its current commit index as the read index.
3. It sends a heartbeat round and waits for a majority to confirm it is still leader.
4. It waits until it has applied up to the read index, reads from the state machine, and replies.

Step 3 is the part that prevents a deposed leader from answering with stale data. One heartbeat round can serve every read that queued in the meantime.

### 9.3 Leader crash in the middle of a write

1. Client sends `(session 12, seq 7)`. The leader appends it and crashes before replying.
2. Followers time out, run PreVote then an election. The new leader commits a no-op.
3. Whether seq 7 survived depends on whether a majority had it. The client does not know.
4. The client's attempt times out. It retries `(12, 7)` against the new leader.
5. If the first attempt had committed, the session table already holds its result and the retry returns it without applying again. If not, the retry applies it now. Either way: applied once, and the client gets a definite answer.

### 9.4 Partition with a stale leader

The old leader is cut off with a minority. It keeps accepting requests but can commit nothing, and CheckQuorum makes it step down within one election timeout. The majority side elects a new leader. Reads sent to the old leader cannot complete, because ReadIndex needs a majority. Writes time out and are retried elsewhere. When the partition heals, the old leader's uncommitted entries are overwritten. PreVote stops it from forcing a pointless election on the way back in.

### 9.5 Restart after a crash

1. The LSM opens, replays its own WAL, and reports its applied index and term.
2. The Raft WAL replays: hard state, then entries.
3. If the engine is ahead of the log (possible after a snapshot install that crashed late), the log is reset to the engine's position. The engine is the source of truth for the snapshot point.
4. The node rejoins as a follower and applies entries after the engine's index as they commit.

## 10. Correctness strategy

Details are in TEST_SPEC.md and EVAL_AND_METRICS.md. The shape:

| Layer | What it checks | How |
|---|---|---|
| Model-based unit tests | LSM vs a plain map, WAL vs a slice, conditions vs a table of cases | Random operations, including crashes and reopens on CrashFS |
| Raft invariants | The safety properties from the Raft paper (election safety, log matching, leader completeness, state machine safety) and durability | White-box assertions after every simulator event |
| Linearizability | The client-visible history against a sequential model | Porcupine, per key, black box |
| Tier 1: deterministic simulation | Whole stack minus the shell under thousands of seeded fault schedules | `quorum-sim` |
| Tier 2: real processes | Real binaries, real disk, real TCP, `kill -9`, pauses, a fault proxy | `quorum-chaos` |
| Planted bugs | That the harness would notice if the system were wrong | 15 known bugs behind a build tag, each must be caught |

Three principles:

1. **Build the checker first.** Milestone 1 is the model, the history recorder and the checker, tested against fake stores that are deliberately wrong. No Raft code exists until the checker has proven it can fail things.
2. **The oracle shares no code with the system.** The checker's model is a separate, simple implementation. If the model reused the server's condition evaluator, a bug in it would be invisible.
3. **A zero is only worth what the harness can detect.** Hence planted bugs, and hence reporting how many operations each run actually completed.

**Wording I will use.** This is evidence, not a proof. Testing can show bugs, not their absence. The README says "0 violations found in N runs" and puts the planted-bug detection rate and the fault model right beside it.

**Fault model.** Crash-recovery nodes with durable storage. Crashes can lose anything not fsynced, including directory entries, and can tear the last write. The network can drop, delay, duplicate, reorder and partition (including one-way and bridge partitions). Processes can pause. Clocks can drift. Not covered: Byzantine behaviour, corruption of fsynced data beyond detection, storage that lies about fsync, membership change.

## 11. Key decisions and tradeoffs

| # | Decision | Alternatives | Why |
|---|---|---|---|
| D1 | Go | Rust, Java, C++ | Garbage collection keeps the code readable for a first systems project. Goroutines and channels fit the shell. MIT 6.5840 labs and Porcupine are Go. Cost: GC pauses show up in p99.9, which I will measure and report. |
| D2 | Write Raft from scratch | etcd/raft, hashicorp/raft | The project exists to understand it. In production I would use a library (section 12). |
| D3 | Raft, not Multi-Paxos | Multi-Paxos (what DynamoDB uses per partition) | Raft is specified tightly enough to implement and test against stated invariants. Same guarantees for this purpose. |
| D4 | Pure core with a deterministic simulator | Goroutines and real time with a fake network (the 6.5840 lab style) | Reproducible failures and thousands of runs per minute. Cost: more design up front and a shell the simulator cannot see. |
| D5 | Two test tiers | Simulation only, or real processes only | Simulation gives volume and replay. Real processes cover the shell, real fsync and real sockets. Each covers the other's blind spot. |
| D6 | Porcupine as the checker | Writing my own checker | I should not grade my own homework with my own checker. Stretch: write a small WGL checker and cross-check it against Porcupine. |
| D7 | Single Raft group | Sharding from day one | Scope. Sets a capacity ceiling of one leader's disk and CPU, which the cost model reflects. |
| D8 | ReadIndex for reads | Reads through the log, or leader leases | Log reads are simplest but each read costs a disk write. Leases are fastest but safety then depends on bounded clock drift. ReadIndex needs no clock assumption for one extra heartbeat round. Stretch: add leases off by default and show the checker catching a violation under clock drift. |
| D9 | Conditions as a JSON tree on the wire, string parser at the edge | Parse expression strings on the server | Keeps the replicated log free of parser behaviour. Smaller surface inside the deterministic core. |
| D10 | Session-based dedup `(session, seq)` | Arbitrary idempotency-key strings with a time-based expiry | Bounded memory (one record per session), no clock in the state machine. Cost: one outstanding write per session. |
| D11 | LSM, not a B-tree | B+ tree (bbolt style) | Writes are sequential, immutable files make snapshots and crash safety simpler to reason about, and it is what the systems I am imitating use. Cost: read and write amplification, which I measure. |
| D12 | Leveled compaction | Size-tiered | Conditional writes read before they write, so read cost matters. Leveled bounds the number of files a read touches. Cost: more write amplification. |
| D13 | Separate Raft log and LSM, with the LSM's own WAL on at first | Raft log stored inside the LSM, or LSM WAL off from day one | Start with the version that is obviously correct (two fsyncs per batch). Then remove the second fsync at M13 as a measured optimisation, and rerun the full fault suite. |
| D14 | HTTP/JSON client API, hand-written binary framing between peers | gRPC and protobuf | DynamoDB's own wire protocol is JSON over HTTP, `curl` works for the demo, and it keeps dependencies at one. In production the peer protocol would be gRPC. |
| D15 | Static membership | Dynamic membership | See non-goals. |
| D16 | Integers only for numbers | Decimal or float | Money in minor units. Floats do not belong near balances. |

## 12. What I would never build in production, and why

The honest answer to "should a fintech team build this?" is no. In rough order of how badly it would go:

1. **My own consensus implementation.** Raft bugs are rare, subtle and lose acknowledged data. etcd's raft library has a decade of production use and Jepsen findings behind it. My harness finding nothing in 10,000 runs is weaker evidence than that by orders of magnitude.
2. **My own storage engine.** Pebble and RocksDB have years of crash, corruption and performance work in them: ingestion, rate-limited compaction, block caches, checksums at every layer, repair tools. Mine has none.
3. **Running it at all, when DynamoDB exists.** See the cost model below. The infrastructure is the cheap part. The on-call rotation, upgrades, backups and capacity planning are what cost money.
4. **Clock-based leases for reads.** A VM pause or a bad NTP step turns a performance trick into stale reads of balances.
5. **Membership changes written by hand.** This is where even careful implementations ship data-loss bugs.
6. **A single Raft group as the whole database.** One leader bounds throughput, one disk bounds data size, and every key shares one failure domain.
7. **Trusting only my own test harness.** Before real money I would want an independent Jepsen-style analysis, a formal model (TLA+) of the protocol changes, and long soak tests on real hardware with real disk faults.
8. **No backups, no point-in-time recovery, no encryption, no auth, no upgrade path.** Each is a project, and each is table stakes.

**When building does make sense.** When you are the storage team at a company whose scale or product needs something no managed service offers. That is not a 10-person fintech.

### 12.1 Cost model

Recomputed at M14 (EVAL 9) with measured inputs. Prices for us-east-1 checked on 20 Nov 2026 from public price trackers that mirror AWS's pages (c7g.large on demand $0.0725/h; gp3 $0.08/GB-month; cross-AZ transfer $0.01/GB in each direction; DynamoDB Standard on demand $0.625 per million write request units, provisioned $0.00065 per WCU-hour). Throughput is the M13 build VM measurement (2 shared vCPUs for all three nodes), so it understates what three real c7g.large instances would sustain.

**Quorum, 3 nodes across 3 AZs.**

```
fixed_per_month    = nodes x (instance_hourly x 730 + volume_gb x gb_month_price)
transfer_per_write = bytes_sent_to_peers_per_write x cross_az_price_per_byte
cost_per_month(W)  = fixed_per_month + W x transfer_per_write
```

| Input | Value | Source |
|---|---|---|
| Instance | c7g.large at $0.0725/h | price check, 20 Nov 2026 |
| Volume | 100 GB gp3 at $0.08/GB-month | same |
| Cross-AZ transfer | $0.02/GB (charged on both sides) | same |
| Bytes sent to peers per write | 4,472, the worst of five runs (491 to 4,472; both followers together, W1) | `results/m13/final.jsonl`, `results/m15/README.md` |
| Sustainable rate | 50% of peak on 2 vCPUs: 887 writes/s (3 nodes) and 605 (5 nodes) at M13; about 2,200 (3 nodes) at v1.3.0 | `results/m13/performance.md`, `results/m16/README.md` |

Fixed: `3 x (0.0725 x 730 + 0.08 x 100) = $182.78/month` (5 nodes: $304.63). Transfer: `4,472 B x $0.02/GB = $0.089 per million writes` (5 nodes: about $0.179). A W1 write replicates only the update, so the best run sent 491 bytes; the spread between runs is most likely resends of in-flight entries when acknowledgements are slow (M15 notes). The worst value is used.

**DynamoDB, same region.**

| Mode | Price per million 1 KB writes |
|---|---|
| On demand | $0.625 |
| Provisioned at 100% utilisation | $0.181 (`$0.00065 per WCU-hour / 3,600 writes`) |
| Provisioned at a realistic 70% utilisation | $0.258 |

**Cost per million writes.**

| Sustained rate | Quorum, 3 nodes | Quorum, 5 nodes | DynamoDB on demand | DynamoDB provisioned at 70% |
|---|---|---|---|---|
| 100 writes/s | $0.785 | $1.338 | $0.625 | $0.258 |
| 1,000 writes/s | $0.159 (above measured capacity) | $0.295 (above measured capacity) | $0.625 | $0.258 |
| 5,000 writes/s | not reachable by one Raft group as measured | not reachable | $0.625 | $0.258 |

**Break-even, infrastructure only.** 3 nodes against on demand: `182.78 / (0.625 - 0.089) = 341 million writes/month`, about **130 writes/s**; against provisioned at 70%: about **410 writes/s**. 5 nodes: 260 and 1,470 writes/s.

**Break-even with people.** Add a quarter of one engineer for on-call, upgrades and capacity work, about $3,300/month fully loaded:

| Against | 3 nodes | 5 nodes |
|---|---|---|
| On demand | 6,503 M writes/month, about **2,480 writes/s** | about 3,080 writes/s |
| Provisioned at 70% | 20,670 M writes/month, about **7,870 writes/s** | about 17,350 writes/s |

Both are above what one group sustains on 2 vCPUs (887 writes/s at 3 nodes at M13, about 2,200 at v1.3.0). Even if a real rig sustains several times the build VM number, the provisioned break-even is past the single-group design's reach. **Quorum never breaks even against provisioned DynamoDB inside the capacity of the design**, and a quarter of an engineer is a generous underestimate for running a database. The planning conclusion stands; the measured inputs made the infrastructure even cheaper and the capacity much lower.

**What strong consistency itself costs** (independent of who runs it):

- Storage: replication factor times the data, 3x or 5x.
- Latency: every write waits for a majority to fsync. Going from 3 to 5 nodes means waiting for the second-fastest of four followers instead of the fastest of two.
- Availability: a minority side of a partition serves nothing.
- Idempotency: one extra small record written per write. On DynamoDB the equivalent (a transaction with a client token) doubles the write units.

## 13. Open questions

| # | Question | Decide by |
|---|---|---|
| Q1 | Reference rig for the performance numbers: a rented 8 vCPU cloud VM with local NVMe for an hour, or my own machine? | Still open after M13: the numbers are labelled build-VM smoke numbers and `make bench-reference` reruns everything; the choice of machine is the owner's |
| Q2 | Is 60 virtual seconds per simulated run the right length, or do shorter runs with more seeds find more per CPU-second? | M5, measured |
| Q3 | Keep the string condition parser if M11 runs long? | Closed at M11: kept |
| Q4 | Run a 3-VM, 3-AZ benchmark as a stretch, to replace injected delay with real network latency? | Not done; stretch goal S4 |

## 14. Where the build differs from this document

Each row has its reasoning in [docs/DECISIONS.md](docs/DECISIONS.md) under the milestone named.

| Section | Planned | Built | Milestone |
|---|---|---|---|
| 8.2 | A `SnapshotMarker` WAL record | No marker; the snapshot (later the engine) is made durable first, then the WAL is rewritten | M6 |
| 8.4 | Immutable memtable and background flush | Flush inside the write; compaction became resumable steps at M13 (A5) | M8, M13 |
| 8.4 | Snapshots streamed in chunks from the engine | Until M15, built in memory as one byte slice and sent one chunk per round trip, which caused the snapshot cascade (FAILURE_LOG). Since M15: raw records streamed from a pinned iterator, up to 8 chunks in flight, written straight into a new engine on the follower; a transfer keeps its snapshot and the log is kept past it | M10, M13, M15 |
| 8.5 | Two fsyncs per write, then A2 and A3 | A2 and A3 shipped, plus A4 to A6 found by profiling; each re-verified by the full fault suite | M13 |
| 8.7 | Configuration as listed originally | Five M13 defaults added to the table | M13 |
| 11 | ReadIndex for reads | As planned; W2 shows reads cost about the same as writes | M13 |
| 12.1 | Assumed throughput and 1.2 KB per follower per write | Measured 887 writes/s sustainable (build VM) and 491 to 4,472 bytes per write to both followers (worst used) | M14, M15 |
| 13 | Q1 decided at M13 | Settled at M15/M16: a GitHub-hosted 4-vCPU runner (the `bench` workflow); build-VM numbers stay labelled | M13, M16 |
| 8.5 | Group commit of client requests | Since M16 every queued item on the loop (peer messages, timers, client requests) shares one batch and fsync; stale requests are not proposed | M16 |

## 15. References

- Ongaro and Ousterhout, "In Search of an Understandable Consensus Algorithm", USENIX ATC 2014. https://raft.github.io/raft.pdf
- Ongaro, "Consensus: Bridging Theory and Practice", PhD thesis, Stanford, 2014. Sections 6.3 (exactly-once), 6.4 (read-only queries), 9.6 (PreVote), 10.2 (performance).
- Elhemali et al., "Amazon DynamoDB: A Scalable, Predictably Performant, and Fully Managed NoSQL Database Service", USENIX ATC 2022.
- Herlihy and Wing, "Linearizability: A Correctness Condition for Concurrent Objects", ACM TOPLAS 1990.
- Athalye, Porcupine. https://github.com/anishathalye/porcupine
- Kingsbury, Jepsen analyses. https://jepsen.io
- Alagappan et al., "Protocol-Aware Recovery for Consensus-Based Storage", FAST 2018.
- O'Neil et al., "The Log-Structured Merge-Tree (LSM-Tree)", Acta Informatica 1996.
- Kirsch and Mitzenmacher, "Less Hashing, Same Performance: Building a Better Bloom Filter", 2006.
- Kleppmann, "Designing Data-Intensive Applications", chapters 3, 5, 7, 9.
- MIT 6.5840 Distributed Systems (formerly 6.824). https://pdos.csail.mit.edu/6.824/
- Tene, "How NOT to Measure Latency" (talk), for coordinated omission.
