# M14: process-level chaos on the v1.0.0 code

Code commit: `c5806e2` (quorumd built from it; every later commit up to the
`v1.0.0` tag changes only docs and results). All six M13 optimisations on, the
Restore fix in. Go 1.24.7, 2-vCPU build VM: Linux, 2 shared vCPUs, local disk with
real fsync, two campaigns running side by side. Same harness and settings as M12
(`results/m12-chaos.md`).

```
$ quorum-chaos --runs 50 --first 1  --bin quorumd --out m14a.jsonl
$ quorum-chaos --runs 50 --first 51 --bin quorumd --out m14b.jsonl
```

## Result

| | |
|---|---|
| Runs | 100 (seeds 1 to 100), 70 with 3 nodes, 30 with 5 |
| Verdicts | **Ok 100**, Illegal 0, Unknown 0, Stuck 0 (all converged: same commit, applied index and state hash on every node) |
| Operations checked | 4,302,581, all definite (0 unknown outcomes); median 46,996 per run, minimum 23,334 |
| Faults | 894: SIGKILL and restart 120, SIGSTOP and SIGCONT 121, node isolated 122, minority cut off 137, one-way link loss 131, delayed links 128, connections reset 135 |
| Checker | at most 3,051 ms per run |
| Wall time | median 46.3 s per run; two 50-run campaigns in 38.6 minutes |

Compared with M12 (same 100 seeds, pre-optimisation code): 1.7 times the
operations (4.30 M vs 2.52 M) in the same wall time, which is the M13 throughput
work showing up under faults.

The planted-bug hunts on real processes (B01, B03, B09) were not rerun; they are
M12's (`results/m12-planted-bugs.jsonl`) and test the harness, not this code.

Raw results: `results/m14-chaos.jsonl` (one line per run, by seed).
