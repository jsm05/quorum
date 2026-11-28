# Resume bullets

Every number links to `results/` at `v1.2.0`. Performance numbers
are from a 2-vCPU test machine; say so if asked.

- Built Quorum, a replicated key-value store in Go from scratch (Raft, an LSM storage engine, DynamoDB-style conditional writes, an idempotent client), with 0 linearizability violations across 10,000 simulated fault runs (16.6M operations, 313k injected crashes, torn writes and partitions) and 100 real-process chaos runs (3.5M operations).
- Validated the test harness by planting 15 known distributed-systems bugs (stale reads, the Raft Figure 8 commit bug, missing fsyncs); all 15 were caught, 12 by random fault schedules, and the harness and benchmarks also caught 8 real bugs in my own code.
- Profiled the cluster and shipped 5 optimisations, each re-verified by the full 10,000-run fault suite before merging, raising peak throughput 2.7x (729 to 1,944 writes/s) and cutting p99 latency from 2.0 s to 46 ms at the same load.

Shorter versions, if space is tight:

- Raft + LSM key-value store in Go; 0 linearizability violations in 10,000 simulated and 100 real-process fault runs.
- 15 of 15 planted bugs caught by the harness; 8 real bugs found in my own code.
- 2.7x throughput and p99 from 2.0 s to 46 ms via profiling, every change re-verified by the fault suite.

Optional fourth bullet, about M15:

- Found and fixed a snapshot bug that left a lagging replica unable to catch up past a few hundred MB: streamed, windowed transfers took a 100 MB catch-up from 66 s to 4 s and made 1 GB recoverable (39 s); the fault suite caught 3 more bugs in the fix before it shipped.

Optional bullet, about M16 (the strongest performance story):

- Benchmarked on a 4-vCPU reference machine, found that followers paid one disk sync per replication message, and batched the server's event loop: peak throughput 1,809 to 4,445 writes/s (2.5x) on the same machine, and an overload collapse to 0 writes/s on a slow disk fixed (3,471 writes/s at 512 clients), re-verified by 100 real-process fault runs.
