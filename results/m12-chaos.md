# M12: process-level chaos

Code commit: `7530e10` (quorumd and quorum-chaos built from it). Go 1.24.7, 2-vCPU build VM: Linux, 2 shared vCPUs, local disk with real fsync, two campaigns running side by side.

## Done-when

| Box | Result |
|---|---|
| 100 runs (70 with 3 nodes, 30 with 5), 45 s each: 0 violations, 0 unknown | **100 of 100 Ok**: 0 Illegal, 0 Unknown, 0 Stuck. 2,516,306 operations checked, all of them definite (0 unknown outcomes) |
| B01, B03 and B09 each caught within 20 real-process runs | B01 at run 2, B03 at run 1, B09 at run 1 |
| The proxy is tested on its own | `TestLinkModes`, `TestLinksAreDirectional` (T12.1) |
| A failing run leaves everything needed in one directory | Node logs and data directories, `history.json`, `visualization.html`, `schedule.txt`, `result.json` (`TestFailedRunKeepsArtifacts`, and the bug-hunt runs below) |
| The suite runs on Linux in CI | `.github/workflows/nightly.yml`: chaos tests, 20 runs, and the three bug hunts on ubuntu-latest; artifacts uploaded on failure |

The first attempt at this campaign was stopped at run 58 by a harness bug (a port collision, see `docs/FAILURE_LOG.md`) and rerun from the start after the fix. Nothing from the first attempt is counted.

## Setup

Each run: N `quorumd` processes on the LSM engine, each in its own data directory; every peer link through a one-way TCP fault proxy; 8 clients through the client library (half follow the leader, half start every request at a random node); a nemesis applying one fault at a time for 35 s, then 10 s without faults; then a convergence check through `/status` (same commit, applied index and state hash on every node, T12.4) and Porcupine on the whole history. All timestamps come from one clock in the harness process.

```
$ quorum-chaos --runs 50 --first 1  --out m12a.jsonl
$ quorum-chaos --runs 50 --first 51 --out m12b.jsonl
$ quorum-chaos --runs 20 --bug B01 --stop-on-fail      # and B03, B09
```

## Result

| | |
|---|---|
| Runs | 100 (seeds 1 to 100), 70 with 3 nodes, 30 with 5 |
| Verdicts | Ok 100, Illegal 0, Unknown 0, Stuck 0 (all converged) |
| Operations checked | 2,516,306, all definite; median 27,033 per run, minimum 14,137 |
| Faults | 891: SIGKILL and restart 117, SIGSTOP and SIGCONT 124, node isolated 122, minority cut off 134, one-way link loss 131, delayed links 127, connections reset 136 |
| Checker | at most 608 ms per run |
| Wall time | median 45.4 s per run; two 50-run campaigns in 38 minutes |

Raw results: `results/m12-chaos.jsonl` (one line per run, by seed).

## Planted bugs on real processes (T12.2, T12.8)

| Bug | What it does | Caught at run | How |
|---|---|---|---|
| B01 | leader answers reads without confirming it still leads | 2 | Porcupine: a paused or cut-off leader served a stale read |
| B03 | leader acknowledges a write before it commits | 1 | Porcupine: an acknowledged write was lost |
| B09 | session deduplication disabled | 1 | Porcupine: a retried write was applied twice |

Raw: `results/m12-planted-bugs.jsonl`. Fault schedule of the B01 run that failed:

```
  +0.012s started 3 nodes
  +1.444s SIGSTOP node 1
  +4.909s SIGCONT node 1
  +5.975s kill -9 node 2
  +7.896s restart node 2
  +9.198s partition: [3] cut off from the rest
 +12.720s partition healed
 +13.982s SIGSTOP node 2
 +18.497s SIGCONT node 2
 +19.013s partition: [1] cut off from the rest
 +23.913s partition healed
 +24.982s partition: [3] cut off from the rest
 +29.567s partition healed
 +31.432s about half the links delayed by 135ms
 +35.001s delays removed
 +35.001s heal: all links pass, every node running
 +45.004s workload stopped after 44578 definite operations
 +45.031s converged
```

## What this does not show

- SIGKILL loses nothing the kernel already accepted; a power cut loses unsynced page cache. Missing-fsync bugs are covered only by the simulator's CrashFS (and B14 by the LSM tests).
- All processes share one machine and one disk; the proxy delays bytes but cannot reorder or duplicate within a TCP stream, or drop single packets. Those faults are covered by the simulator's network.
