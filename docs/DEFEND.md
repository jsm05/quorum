# Defending Quorum

Every "Defend it" question from MILESTONES.md, with the answer I would give and
where in the code to point. Numbers come from `results/`; workspace numbers are
labelled as such.

---

## M1. Oracle first

**1. Define linearizability in one sentence. Give a three-operation history that violates it.**
Every operation appears to take effect at one instant between its call and its
return, and the order of those instants is a legal sequential history. Violation:
`put(x,1)` returns, then `put(x,2)` returns, then a later `get(x)` returns 1. The
get started after the second put finished, so it must see 2.

**2. A write times out. Why must it stay in the history, and how is it represented?**
It may or may not have taken effect. Dropping it would let the checker reject a
correct history (a read that saw the write) or accept a wrong one. It stays as an
operation with an open end: its return time is infinity and its output unknown,
so Porcupine may place it anywhere after its call, or treat it as never applied.
`internal/check`.

**3. Why does the checker's model share no code with the server?**
A shared bug would make both agree on the wrong answer. The model in
`internal/check` is a few dozen lines of map operations written from the spec,
and the five broken fakes in M1 (`results/m1-broken-fakes.md`) show it catches
wrong behaviour before any real code existed.

**4. Checking linearizability is NP-hard. Why is it still fast enough here?**
Porcupine partitions the history by key (the model is per key), so each search is
over a few hundred operations, and it prunes with memoisation of (linearized set,
state). With 5 keys and 8 clients the per-run check is milliseconds (`check_ms`
in the headline JSON).

## M2. Deterministic simulator

**1. Why is the simulator single-threaded?**
So one seed gives exactly one execution. Every source of nondeterminism (time,
network, disk, scheduling, randomness) is an event on one queue driven by one
seeded RNG. `lint-core` forbids goroutines, `sync`, `os`, `net` and wall-clock
time in the core packages so nothing can sneak around it.

**2. What exactly does CrashFS forget on a crash, and which real-world event is that modelling?**
File bytes after the last `Sync`, and any create, rename or remove whose directory
was not synced afterwards. It can also keep a torn prefix of the last unsynced
write. That models a power cut or kernel crash: the page cache is gone, the disk
keeps what was flushed. `internal/vfs/doc.go`.

**3. Name two kinds of bug the simulator cannot find.**
Bugs in the real shell it replaces (TCP framing, goroutine races in
`internal/server`, OS fsync semantics), and bugs in faults it does not model
(corrupted synced bytes, clock jumps beyond drift, disks that lie about fsync).
M11 and M12 cover the first with real processes; the second is in RISKS.md.

**4. How do you know two runs of the same seed are really identical?**
Each run hashes its event trace (`trace_hash` in the JSON). The determinism test
runs seeds twice and compares hashes; M10 fixed three map-order iterations that
broke it (DECISIONS).

## M3. WAL and elections

**1. Why must `votedFor` be fsynced before the vote is sent?**
Otherwise a node can vote, crash, forget, restart and vote again for someone else
in the same term. Two candidates each get a majority, two leaders in one term,
and they can commit different entries at the same index. Planted bug B05; caught
at seed 44 as INV-6.

**2. Walk through a split vote and how it resolves.**
Two followers time out together, both become candidates in term t and each gets
its own vote plus maybe one more; nobody reaches a majority. Both time out again
after a fresh random timeout in [T, 2T]; whoever fires first starts term t+1 and
usually wins before the other wakes up.

**3. What does PreVote prevent?**
A node cut off from the cluster keeps timing out. Without PreVote it bumps its
term each time; when it comes back its high term forces the healthy leader to
step down. With PreVote it first asks "would you vote for me?" without changing
its term, and nobody with a live leader says yes. FAILURE_LOG M3 is a bug in
exactly this.

**4. How does the WAL tell a torn write from corruption, and where is that rule imperfect?**
Each record has length and CRC32C. A bad or short record at the tail of the last
segment is a torn append and is cut off; a bad record anywhere else is corruption
and opening fails. Imperfect: a corrupt record in the middle of the last segment
looks like a torn tail, so synced records after it are dropped (RISKS R-COR-6).

## M4. Replication

**1. Explain Figure 8 and the rule that fixes it.**
A leader can see an entry from an earlier term on a majority and still not be
allowed to commit it: a later leader without it can overwrite it. The rule: a
leader only commits entries from its own term by counting replicas; earlier
entries commit indirectly when one of its own commits after them. B04 breaks it;
`raft.TestFigure8` catches it.

**2. Why can a follower's uncommitted entries be deleted, but committed ones never?**
An uncommitted entry may not be on a majority, so a new leader may not have it
and its log wins. A committed entry is on a majority, and the election rule (vote
only for logs at least as up to date) means every future leader has it.

**3. Why does a leader only count itself toward a quorum after its own fsync?**
If it counted an entry it had not persisted, a majority could be "it plus one
follower" with only one durable copy; a crash of the leader leaves the entry on
one node, which may not win the next election. `maybeCommit` uses `stabled`
(INV-8).

**4. What is the no-op entry for?**
A new leader cannot know which entries from earlier terms are committed. It
appends a no-op in its own term; once that commits, everything before it is
committed too (Figure 8 rule), and ReadIndex can start serving.

## M5. KV state machine

**1. Why evaluate the condition at apply time and not when the request reaches the leader?**
At propose time the leader's state does not include entries ahead of this one in
the log. Two conditional debits proposed together would both see the old
balance. At apply time every node evaluates in log order on the same state. B10
does it at propose time and is caught at seed 1.

**2. A client times out and retries. Both attempts end up in the log. What happens at apply?**
Both carry the same (session, seq). The first applies and its result is stored in
the session table; the second finds seq already applied and returns the stored
result without changing anything. B09 disables this; caught as INV-9.

**3. Why is the session table part of the replicated state and not kept in the leader's memory?**
Leaders change. The retry may land on a new leader, which must know the first
attempt applied. It also has to be identical on every node so deduplication
gives the same answer everywhere, and it has to survive restarts and snapshots
(B11).

**4. What does `ErrUnknownOutcome` mean, and why is returning it more honest than retrying forever?**
The client could not learn whether the write applied before its deadline. It
might have. Retrying forever hides a real failure from the caller; returning it
lets the caller decide (reconcile, alert). The checker keeps such writes open.

## M6. Snapshots and reads

**1. Why does ReadIndex need a heartbeat round?**
A leader that has been partitioned away may not know a new leader exists. Without
confirming it still leads (a majority answers a heartbeat after the read
arrives), it can serve a stale read. B01 is exactly that; caught at seed 14 and on
real processes in M12.

**2. What breaks if the session table is left out of the snapshot?**
A node restored from the snapshot has no record of applied (session, seq) pairs,
so a retry of an already-applied write applies again on that node, and its state
diverges. B11; caught as INV-11 at seed 1.

**3. A node crashes halfway through installing a snapshot. What state is it in after restart?**
The old state or the new one, never a mix. `LsmSM.Restore` builds a new engine
directory, fsyncs it, then switches an `ENGINE` pointer file (write temp, fsync,
rename, fsync dir). Before the rename is durable the old engine is current;
after, the new one. Start then reconciles the Raft log against the engine's
applied index. `TestCrashDuringRestore` crashes at every filesystem operation.

**4. ReadIndex vs leases: what does each assume, and why did I pick ReadIndex?**
ReadIndex assumes nothing about clocks; it costs a heartbeat round per read
batch. Leases assume bounded clock drift and no long pauses; a GC or VM pause
past the lease makes the old leader serve stale reads. For balances, wrong is
worse than slow.

## M7 to M9. Storage engine

**M7.1 Why a skip list and not a sorted slice or a hash map?**
Ordered iteration (needed for flush and scans) with O(log n) inserts. A sorted
slice is O(n) per insert; a hash map has no order.

**M7.2 What exactly is lost if the process dies between the WAL append and the fsync?**
Nothing if the OS stays up (the bytes are in the page cache). On a power cut, the
unsynced records, which were never acknowledged. With A3 on, the engine's WAL is
off and the Raft log plays this role.

**M7.3 Why does a batch need to be atomic for Quorum specifically?**
One Raft entry writes the item, the session record and the applied index. If a
crash kept the item but not the applied index, restart would apply the entry
again; if it kept the index but not the item, the write would be lost.

**M8.1 Why do 10 bits per key and 7 hash functions give about 1% false positives?**
FP ≈ (1 − e^(−k/b))^k with b = 10, k = 7: (1 − e^(−0.7))^7 ≈ 0.5034^7 ≈ 0.82%.
Measured 0.825% on 1,000,000 keys (`results/m8-lsm.md`).

**M8.2 Why does replacing `CURRENT` need a directory fsync?**
The rename is a change to the directory. Without syncing the directory a crash can
undo it, leaving CURRENT pointing at an old manifest whose tables may be gone.
B14; `lsm.TestCrashDuringOpen`.

**M8.3 Why can a bloom filter never give a false negative, and how did I test that?**
Adding a key sets all its k bits; nothing ever clears a bit. A lookup for an added
key finds them all set. The test adds keys and asserts every one is reported
present; the planted-bug run would also catch a filter that skipped a key.

**M8.4 Why must the bloom hash be stable across process restarts?**
Filters are written into SSTables and read by later processes. Go's `maphash`
uses a random seed per process, so after a restart every lookup would hash
differently and miss (false negatives). FNV-1a is fixed.

**M9.1 Why can a tombstone only be dropped at the bottom level?**
An older version of the key may sit in a lower level. Dropping the tombstone
above it resurrects the old value. B13; `lsm.TestNoResurrection`.

**M9.2 What is my write amplification, and what would I change to lower it?**
About 4.7 under W1 in M13 (8.7 in the M9 engine benchmark with small tables).
Lower it with bigger level ratios, size-tiered L0, or by keeping values out of
the LSM (WiscKey). A3 cut it from 5.3 to 4.5 by dropping the engine WAL.

**M9.3 Leveled vs size-tiered: what did my choice cost?**
Leveled gives low space amplification (1.2 to 1.3 measured) and fast reads (one
table per level), and pays in write amplification and compaction CPU, which shows
up as step compaction at 10.9% of the leader's CPU at peak.

**M9.4 How does a snapshot stay valid while compaction deletes files?**
Tables are reference counted. The snapshot's iterator holds a reference to every
table it reads; a compaction that replaces a table drops the version's reference,
and the file is deleted only when the last reference goes. Snapshot stripes keep
the versions it needs during compaction.

## M10. LSM as the state machine

**1. The node crashes after the engine applied entry 500 but before anything else noticed. What happens on restart?**
The engine's own meta key says applied = 500 (if that batch was durable). Start
reads it and reconciles: Raft log entries up to 500 are not applied again, entries
after are replayed. If the batch was not durable, the engine says 499 and 500 is
replayed from the Raft log.

**2. Why is there no separate snapshot file?**
The engine already is a durable copy of the state at its applied index. A snapshot
is a pinned engine iterator serialised on demand. A separate file would be a
second copy to keep consistent.

**3. Why is the log only truncated up to the engine's durable index?**
Anything after that index exists only in the Raft log. Truncating past it and then
crashing would lose committed entries on that node. With A3 (engine WAL off) the
durable index is the flushed index: `Checkpoint` flushes before the node cuts the
log.

## M11. Real cluster

**1. Why one event-loop goroutine instead of a mutex around the Raft state?**
The node code is the same deterministic code the simulator runs; it must not know
about threads. One goroutine owning it means no locks, no lock-order bugs, and
group commit for free: the loop drains everything queued into one batch.

**2. Where does group commit happen in my code?**
`internal/server/server.go`, the loop: it takes up to `MaxBatch` (256) queued
requests and proposes them inside one `node.Batch`, so they share one WAL write
and fsync.

**3. What happens to a request when the proposal queue is full, and why is that better than queueing?**
It gets 429 at once. An unbounded queue turns overload into unbounded latency and
memory, and every request eventually times out. Rejecting early keeps latency
bounded for the requests that are accepted and tells the client to back off.

**4. Why can the transport drop a message without breaking anything?**
Raft assumes a lossy network: AppendEntries is retried from the leader's
`nextIndex`, votes are re-requested on the next timeout, heartbeats repeat.
Dropping under backpressure is just loss.

## M12. Process-level chaos

**1. What does SIGKILL not test that a power cut would?**
SIGKILL kills the process, but the kernel keeps the page cache, so unsynced writes
survive. Power-loss behaviour is covered by CrashFS in the simulator, which drops
everything unsynced and can tear writes.

**2. The proxy sits on TCP. Which network faults can it not produce?**
Reordering and duplication within a connection (TCP prevents them), and corrupted
bytes. The simulator's network does reorder (F9) and duplicate (F10).

**3. Why are all client timestamps taken in one process?**
Linearizability compares call and return times across clients. One monotonic
clock makes those comparable; clocks in different processes are not.

**4. Simulation found nothing and real processes found nothing. What am I still not entitled to claim?**
That Quorum is correct. Tests show no bug was found under the faults I modelled,
in the runs I did. Not: faults outside the model, longer runs, other hardware, or
a proof. It is evidence, weaker than a decade of production or a TLA+ model.

## M13. Benchmarks

**1. What is coordinated omission, and how does my generator avoid it?**
A closed-loop generator waits for each response before sending the next, so when
the server stalls the generator stops sending and the stall shows up as one slow
request instead of many. My open-loop generator draws arrivals from a seeded
Poisson schedule regardless of the server and measures latency from each
request's scheduled arrival, so queueing shows. `TestOpenLoopSeesStall`: against
a server that stalls, open-loop p99 is 971 ms while closed-loop p99 is 1.3 ms.

**2. Where does a write spend its time at p50 and at p99?**
Workspace, 3 nodes, config D, 50% load: at p50, about 3.9 ms total, of which
queue wait 0.1 ms, leader fsync 0.4 ms, and the rest waiting for a follower to
acknowledge (1 ms of injected round trip plus its fsync and loop). Above p99,
almost all of it is commit wait: hundreds of milliseconds waiting for a follower,
while the leader's own fsync p99 is 4.5 ms and its longest loop turn 145 ms. See
`results/m13/performance.md` for the follower breakdown.

**3. Why is 5-node throughput lower than 3-node? What did I predict?**
The leader sends every entry to 4 followers instead of 2 (double the encoding and
network work), the commit waits for the second-fastest of four, and here all 5
nodes share 2 vCPUs. Predicted −23% (8,500 vs 11,000); measured −32% (1,211 vs
1,774 writes/s, workspace).

**4. After turning the LSM WAL off, what makes that safe? What would break if the log were truncated too early?**
The Raft log already holds every entry durably, and the engine records its
applied index in the same batch as the data. After a crash the engine comes back
at its last flushed state and the node replays the Raft log from there. The one
rule is that the node only cuts the Raft log behind a checkpoint, and with the
WAL off a checkpoint flushes the memtable. Cutting the log past the flushed index
would lose every entry between the flushed index and the cut on that node.

## M15. Snapshot streaming

**1. Why did a lagging follower never catch up before M15?**
Three things together. Each chunk waited for the previous one's reply, so 100
MB took 66 s. Every checkpoint (every 10,000 entries, about 6 s under load)
restarted the transfer from chunk 0, so a transfer longer than 6 s never ended.
And every heartbeat resent the current chunk, which forked another copy of the
transfer: 4.9 million chunks in the reproduction test.

**2. Why can't the leader cut its log while a snapshot is in flight?**
The follower installs the snapshot at index S and then needs entries S+1 on
from the leader's log. If the leader cut past S, the follower would need yet
another snapshot. `SnapshotFloor` stops the node cutting past the lowest S in
flight.

**3. Why name each transfer?**
A follower part-way through transfer A of snapshot S asked a new transfer B of
the same S for chunk 9 while B had only sent 8, and the leader ignored it
forever (seed 1827). With names, a chunk 0 with a new name tells the follower
to start over, and the leader ignores replies about other transfers.

**4. What happens if a follower crashes in the middle of a transfer?**
Chunks go into a new engine directory that nothing points to yet, so after the
crash the old engine is current and the partial one is removed at open. The
follower's Raft has forgotten the transfer, so it rejects the next chunk asking
for chunk 0, and only that explicit request restarts the transfer.
`TestCrashDuringStreamedRestore` crashes at every filesystem operation.

**5. The fault suite failed on your fix. What does that say?**
That the 10,000-seed rule works: the first run found three bugs in new code
that passed every unit test I had written for it. It is also why the simulator
now sends 64-byte chunks: with real chunk sizes, every simulated transfer was
one chunk and none of that code ran under faults.

## M16. Batching and overload

**1. Why did twice the CPUs give the same peak?**
Because the cluster was waiting, not computing. Each follower did one WAL
write and fsync per AppendEntries (0.99 fsyncs per entry), so the commit rate
was bounded by follower fsyncs, and the leader used about half a core.

**2. Why is it safe to step many messages before one persist?**
Raft only requires that nothing is sent that depends on state not yet durable.
`drain` persists the whole Ready (all entries and the hard state from every
message in the batch) before sending any reply, and
`TestBatchedReceivesPersistOnceBeforeReplying` checks it. etcd's raft works the
same way.

**3. Why did a slow disk make the cluster collapse instead of just slowing down?**
Requests queued past the client's 1 s attempt timeout, the client retried, and
both attempts became log entries, each replicated and fsynced. More retries,
longer queue, more retries. Now a request whose client has gone, or that
waited more than 1 s, is not proposed; the client's retry carries the same
(session, seq), so nothing is lost or applied twice.

**4. Which of the two fixes mattered?**
Depends on load. At 128 sessions on a slow disk only batching mattered (299 to
3,094 writes/s). At 512 either one alone stopped the collapse. That is why the
ablation switches exist.
