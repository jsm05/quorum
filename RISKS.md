# Quorum risks

What can go wrong, how I will notice, and what I do about it. IDs are referenced from the other docs.

Likelihood and impact: H high, M medium, L low.

## Top five

| # | Risk | Why it is at the top |
|---|---|---|
| 1 | R-COR-1: the zero is vacuous | The whole project rests on one number. If the harness cannot fail, the number means nothing. |
| 2 | R-LRN-1: I cannot defend code I did not type | The goal is to own the project in an interview, not to have a repo. |
| 3 | R-SCO-1: fourteen sessions next to two internships | The most likely way this fails is by not finishing. |
| 4 | R-ENV-1: the build workspace cannot fetch most Go dependencies | Already confirmed. It shaped the design. |
| 5 | R-CLM-1: overclaiming ("proof", "mini DynamoDB") | One loose sentence in the README undoes the credibility the harness earns. |

## Correctness and evidence

| ID | Risk | L | I | Early warning | Mitigation | Fallback |
|---|---|---|---|---|---|---|
| R-COR-1 | The checker passes because the system did little, or the faults never hit anything interesting. | M | H | Low operation counts, few leader changes, zero snapshots in the run summary. | Run validity bar and coverage counters (EVAL 2.5). Planted bugs must all be caught (EVAL 3). Checker built and tested on broken fakes before any Raft code (M1). | Change the profile until coverage counters move. Report the gap if one remains. |
| R-COR-2 | The oracle shares a bug with the implementation, so both agree on a wrong answer. | M | H | Model and server import the same package. | The Porcupine model is a separate implementation that must not import `internal/kv`. `MemSM` is cross-checked against it (T5.6). A second, independent check through the committed log (log-witness). | |
| R-COR-3 | The simulator is not actually deterministic: map iteration order, a stray goroutine, `time.Now`, the global random source. | H | H | The same seed gives two different trace hashes. | Determinism test on every push across the full stack (T2.1). A CI check that fails the build if core packages contain a `go` statement or import `time` for the clock, `math/rand` globals, `os` or `net` directly. Code rule: sort before iterating a map. | Bisect with the trace diff, which shows the first event that differs. |
| R-COR-4 | The simulator is kinder than reality: CrashFS models a simple disk, the network model is my guess. | M | M | Tier 2 finds something Tier 1 never does. | Tier 2 on real processes. Limits stated next to the numbers (TEST_SPEC 7). | Stretch S6, power-loss emulation. |
| R-COR-5 | Too many unknown-outcome writes make the linearizability check explode (the problem is NP-hard). | M | M | `Unknown` verdicts, check time climbing. | Every schedule ends healed so retries resolve. Per-key partitioning. 60 s limit with `Unknown` counted as a failure, never a pass. | Shorter runs, more keys, or fewer clients per key. Re-register the profile and rerun everything. |
| R-COR-6 | Corruption inside the last WAL segment is mistaken for a torn tail, and fsynced entries are silently dropped. | L | H | Not detectable in v1. | Documented limit. Everywhere else, a bad checksum stops the node. | Preallocated zeroed segments or protocol-aware recovery. Not planned. |
| R-COR-7 | A Raft bug that needs a rare interleaving (the Figure 8 class) survives 10,000 random schedules. | M | H | A planted bug needs thousands of seeds, or only the scripted test catches it. | Scripted scenarios straight from the paper (Figures 7 and 8). Invariants fire earlier than client-visible symptoms. Seeds-to-detect is reported so the reader can judge. | Stretch S8, a TLA+ model. |
| R-COR-8 | AI-written code that reads well and is subtly wrong. | H | H | A milestone "looks done" before its tests exist. | Tests from TEST_SPEC are written first in every session. A milestone is done only when its boxes pass with output shown. I review every diff. | Rewrite the suspect function by hand against the paper. |
| R-COR-9 | The planted bugs are strawmen, so "15 of 15" flatters the harness. | M | M | Every bug is caught in under 10 seeds. | The list includes subtle ones (B04, B11, B12, B14). Seeds-to-detect is published. Every real bug the harness finds is added to the planted list where it can be expressed as a switch. | |
| R-COR-10 | The simulator's client and the real client drift apart. | M | M | Tier 2 shows client behaviour Tier 1 never produced. | One written protocol (DESIGN 8.6). Real client covered by T11.4, T11.6 and Tier 2. | |
| R-COR-11 | An optimisation (A2 or A3) introduces a safety bug. | M | H | | Each one sits behind a flag and ships only after a full 10,000-seed run and a 15 of 15 bug run on the commit that enables it. | Drop the optimisation and write up why. A2 is the first to go. |
| R-COR-12 | A failing seed gets "fixed" by weakening the test. | M | H | A core fix and a change to `check/` or the nemesis in the same commit. | Failing seeds become permanent regression seeds. Any change to the checker, model or nemesis is logged in `docs/DECISIONS.md` with the reason. | |

## Environment and tooling

| ID | Risk | L | I | Early warning | Mitigation | Fallback |
|---|---|---|---|---|---|---|
| R-ENV-1 | The chat workspace where sessions build cannot reach the Go module proxy, `go.dev`, or vanity import hosts. Checked on 17 Nov 2026: `proxy.golang.org`, `sum.golang.org`, `gonum.org` and `gopkg.in` are all blocked. GitHub is reachable. | Confirmed | H | `go get` fails with "Forbidden". | Standard library plus one dependency. Porcupine `v1.3.1` fetches with `GOPROXY=direct` because it lives on GitHub and has no dependencies of its own. It is vendored in M1. No gRPC, no protobuf, no histogram library (`hdrhistogram-go` was tested and fails on its transitive dependencies). | If a dependency is ever truly needed, I add it from my own machine and commit `vendor/`. |
| R-ENV-2 | The workspace has Go 1.24.7, which is past upstream support. Current stable is 1.26. | Confirmed | L | | `go.mod` says `go 1.24`. CI runs both 1.24 and stable. No features newer than 1.24. | |
| R-ENV-3 | A command there can run for 10 minutes at most, and background jobs die after a reply. A 10,000-seed run does not fit. | Confirmed | M | | Runs are chunked and append to one results file (EVAL 2.6). The full run is also a manually triggered GitHub Actions workflow. Simulator speed has a budget (T10.10). | |
| R-ENV-4 | The workspace has 2 shared vCPUs. Performance numbers from it are meaningless. | Confirmed | M | | Smoke tests only there. Reference rig chosen at M13 (DESIGN Q1). | |
| R-ENV-5 | Every chat starts with no memory of the last. | Confirmed | M | A session re-decides something already decided. | The repo is the handover: `docs/PROGRESS.md`, `docs/DECISIONS.md`, the kickoff prompt. If a session stops mid-milestone, PROGRESS.md says exactly where. | |
| R-ENV-6 | My own machine differs from Linux CI: signals (no SIGSTOP on Windows), rename over an open file, fsync behaviour, no `make`. | M | M | Tests pass in CI and fail locally, or the reverse. | Linux in CI is the reference platform. Tier 2 pause faults sit behind a Unix build tag. The README gives plain `go` commands next to every `make` target. WSL2 for local Tier 2 runs if needed. | |
| R-ENV-7 | fsync does not mean the same thing everywhere (virtual disks, laptops, some cloud volumes acknowledge early). | M | M | The fsync probe reports a p50 under 50 microseconds. | The probe runs before every benchmark and its result is published with the numbers. | Label the results as "disk not syncing" and do not use them for the headline. |
| R-ENV-8 | GitHub Actions minutes on a private repo are limited. | M | L | Usage warnings. | Nightly job stays small (2,000 seeds and 20 chaos runs, about 30 minutes). The full headline is manual. Check the actual quota when setting up CI in M1. | Run headline chunks in the chat workspace. |
| R-ENV-9 | Tier 2 is flaky for reasons that are not Quorum's fault: port clashes, slow starts, a busy CI runner. | H | M | `HarnessError` count rising. | `HarnessError` is its own verdict and is the only one that may be rerun. Ports allocated by the harness. Generous startup waits. An `Illegal` verdict is never retried away. | |

## Scope and schedule

| ID | Risk | L | I | Early warning | Mitigation | Fallback |
|---|---|---|---|---|---|---|
| R-SCO-1 | Fourteen sessions do not fit in the break next to two internships. | H | H | Behind by more than two milestones at the midpoint. | Order puts the proof first. Cut lines in MILESTONES: M6 alone is a complete story. | Short path: M1 to M6, M11, reduced M12 and M13, M14. The LSM becomes "next". |
| R-SCO-2 | The LSM takes more than three sessions. Compaction is the usual sink. | M | M | M9 does not close in one session. | The model-based test exists from M7, so progress is always measurable. | Replace leveled compaction with a single full merge. Replace pinned snapshots with a brief write pause while streaming. Record both in DECISIONS.md. |
| R-SCO-3 | A milestone does not fit one session. M5 and M11 are the biggest. | M | M | Session plan lists more than about 1,200 lines. | Split points chosen now. M5: state machine and sessions, then sim client and checker runs. M11: server and transport, then client and CLI. | Run it as two sessions and note it in PROGRESS.md. |
| R-SCO-4 | Scope creep: membership changes, sharding, transactions, "just one more feature". | M | H | Work starts on anything in the non-goals table. | Non-goals are written down with reasons. Stretch list only opens after M14. | |
| R-SCO-5 | Treating persistence as an asynchronous event (needed for A2 and for simulating slow disks) complicates the driver. | M | M | M3 driver is hard to read. | Baseline behaviour stays "everything waits for the fsync". Only A2 relaxes it, behind a flag. | Drop A2. |
| R-SCO-6 | The full-stack simulator is too slow for 10,000 seeds. | M | M | Median run over 250 ms. | Profile it (M10). Shorter virtual runs with more seeds may find more per CPU-second anyway (DESIGN Q2). | Change the profile before the headline run, never after. |
| R-SCO-7 | Snapshot transfer walks every key, which is linear in data size. | L | L | Slow InstallSnapshot at 1 GB. | Measured in EVAL 7 and stated. Fine at this scale. | Ship table files instead. Not planned. |

## Benchmarks

| ID | Risk | L | I | Early warning | Mitigation |
|---|---|---|---|---|---|
| R-PERF-1 | Coordinated omission makes latency look better than it is. | H | H | Closed-loop p99 far below open-loop p99. | Latency is measured open loop from the scheduled arrival time (EVAL 5.4), and the generator is tested against a stalled server (T13.2). |
| R-PERF-2 | Single-machine numbers get read as cluster numbers. | H | M | | Configs L and D are both shown and labelled. Injected delay is called injected. Stretch S4 for a real network. |
| R-PERF-3 | The load generator is the bottleneck because it shares the machine. | M | M | Generator CPU near 100%, or throughput flat as servers get faster. | Record generator CPU. Pin processes to cores where possible. Say so if it is the limit. |
| R-PERF-4 | JSON over HTTP dominates the profile and hides the consensus and storage story. | M | M | Top of the CPU profile is encoding. | Publish the breakdown (EVAL 5.7) and say it plainly. It is a real consequence of decision D14. |
| R-PERF-5 | A noisy rig: laptop thermal throttling, other processes, a busy cloud host. | M | M | Wide min-to-max across repetitions. | Three repetitions with min and max. Prefer a rented VM for an hour over a laptop. |
| R-PERF-6 | Targets are missed. | M | L | | Report the real numbers and explain the gap in the predictions table. Hitting the target is not the goal. Knowing why is. |
| R-PERF-7 | Garbage collection pauses show up in p99.9. | M | L | p99.9 many times p99. | Report it. Note what `GOGC` tuning changes. |

## Learning and defensibility

| ID | Risk | L | I | Mitigation |
|---|---|---|---|---|
| R-LRN-1 | I cannot defend code I did not type. | H | H | After every session: read it all, answer the "Defend it" questions in `docs/DEFEND.md` from memory, break it with a planted bug and explain the violation, rewrite the named function by hand. Code rules keep it readable. |
| R-LRN-2 | Learning Go and distributed systems at the same time. | H | M | The order puts concurrency last: no goroutines until M11. Before that it is structs, interfaces and functions. Each milestone lists the Go it needs and what to watch first. |
| R-LRN-3 | An interviewer goes straight to what I did not build: membership changes, sharding, transactions, multi-region. | H | M | The non-goals table has a "what it would take" column. I should be able to talk through each for two minutes. |
| R-LRN-4 | Details fade by interview time. | M | M | `docs/DEFEND.md` and `docs/FAILURE_LOG.md` double as revision notes. |
| R-LRN-5 | "How much of this did you write yourself?" | H | M | Have a straight answer ready about how it was designed and built, and back it by being able to whiteboard any component and walk through any bug in the failure log. |

## Claims and presentation

| ID | Risk | L | I | Mitigation |
|---|---|---|---|---|
| R-CLM-1 | Calling test results a proof. | M | H | Wording rule (EVAL section 1, rule 8): "0 violations found in N runs", always with planted-bug results and the fault model beside it. The limits list (TEST_SPEC 7) is linked from the README. |
| R-CLM-2 | "Mini DynamoDB" promises more than exists. DynamoDB is sharded, uses Multi-Paxos, and does a great deal more. | M | M | The README says "one DynamoDB partition" and lists what is missing near the top. |
| R-CLM-3 | The origin story gives away internal details from my internship. | M | H | Generic wording only: no company name, no ticket numbers, no code. A TODO in DESIGN section 2 to check what I am allowed to share before the repo goes public. |
| R-CLM-4 | Numbers from different commits get mixed in one table. | M | M | One commit per claim (EVAL section 1, rule 1). The README names the tag. |
| R-CLM-5 | The cost model uses stale or assumed prices. | H | L | The worked example in DESIGN 12.1 is labelled as an example. Prices are looked up again at M14 with links and dates (EVAL 9). |
| R-CLM-6 | The repo is private, so nobody can verify anything. | M | M | Decide at M14 whether to make it public. Before that: confirm nothing from work is in it and R-CLM-3 is closed. |

## Review points

Re-read this file at three moments and update it: after M2 (is the simulator what I hoped?), after M6 (is the Tier A headline honest?), and before M14 (does the README claim only what the evidence supports?).

## M14 review (20 Nov 2026)

Re-read against the README's claims and Limitations section.

| ID | What happened | README |
|---|---|---|
| R-COR-1 | Every run set reports its operation, fault, snapshot, flush and leader-change counts; one A3 run under the 500-operation bar was excluded and explained (`results/m13/suites/notes.md`). | Tier 1 row says "valid of 10,000" |
| R-COR-7 | Happened. After A6, B04 (Figure 8) is caught only by the scripted test; after A3, B14 too. | Stated in "Would the harness notice a bug?" |
| R-COR-11 | Each of A2 to A6 passed the full suite on its own commit. The one bug an optimisation introduced (Restore under step compaction) was found by a benchmark, not the suite, because the simulator's snapshots are tiny. | In the bugs table |
| R-ENV-4 | The rig was not chosen (Q1); every performance number is labelled a workspace smoke number and `make bench-reference` reruns them. | Status line and Performance section |
| R-SCO-7 | Underestimated at M13: the transfer was built on the event loop as one slice and sent one chunk per round trip (66 s for 100 MB), so a lagging follower never caught up past a few hundred MB. Fixed in M15 (39 s for 1.1 GB). What is left: a follower that falls behind needs a full snapshot. | Limitations |
| R-CLM-3 | The origin story names no company and no system. Still to confirm before going public: nothing in the repo comes from work. | |
| R-CLM-5 | Prices re-checked on 20 Nov 2026 from price trackers, not AWS's own pages (the workspace cannot fetch them); stated in DESIGN 12.1. | Production section |
| R-CLM-6 | Open: making the repo public is the owner's call. | |
