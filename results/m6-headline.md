# M6: Tier A headline, 10,000 seeds

Code commit: `619da84`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs). Full stack minus the LSM: Raft with PreVote and CheckQuorum, the WAL on CrashFS, the in-memory key-value state machine with sessions, snapshots and InstallSnapshot, and ReadIndex reads. The LSM replaces the in-memory state machine in M10; this headline is then run again on the full stack.

Run shape (EVAL 2.2): seeds 1 to 10,000. Seed s picks its fault profile by s mod 10 (0-6 `mixed`, 7 `crash-heavy`, 8 `partition-heavy`, 9 `snapshot-heavy` with snapshots every 50 entries, 256-byte chunks and 4 KiB WAL segments) and its cluster size by (s div 10) mod 5 (0-2: 3 nodes, 3-4: 5 nodes). Each run: 60 s of faults, heal, 15 s quiet; 8 clients on 5 keys.

Checked in every run: Porcupine on the client history, the log witness, INV-1 to INV-12 (INV-3 every 2,000 events and at the end), and a stable leader within 5 s plus full convergence after the final heal.

```
$ quorum-sim --system raft-kv --profile headline --seeds 1-2000      --out results/m6-headline.jsonl
$ quorum-sim --system raft-kv --profile headline --seeds 2001-4000   --out results/m6-headline.jsonl --append
  ... up to 10000
```

(The CLI summary line says "3 nodes" because it prints the --nodes flag; in the headline profile the seed picks the size.)

## Result

| | |
|---|---|
| Runs | 10,000 (seeds 1 to 10,000, none skipped) |
| Verdicts | Ok 10,000, Illegal 0, Unknown 0, Stuck 0 |
| Healed at the end | 10,000 of 10,000 |
| Cluster sizes | 3 nodes: 6,000, 5 nodes: 4,000 |
| Profiles | mixed 7,000, crash-heavy 1,000, partition-heavy 1,000, snapshot-heavy 1,000 |
| Client operations checked | 16,523,419 (869 unknown outcome, 0.005%) |
| Definite operations per run | median 1,681, minimum 487 |
| Conditional writes | 3,011,271 succeeded, 4,012,486 failed their condition |
| Log entries committed | 11,873,626 |
| Faults injected | 313,566: F1:35,895 F2:36,101 F3:36,042 F4:26,262 F5:26,082 F6:26,387 F7:26,039 F8:20,291 F9:17,070 F10:20,091 F11:26,019 F12:17,287 |
| Leader changes | 93,850 |
| Snapshots taken / installed from a leader / restores (install or restart) | 150,825 / 12,091 / 63,513 |
| Wall time | 16 minutes of CPU in total, 95 ms per run |

**Validity bar (EVAL 2.5): 1 run(s) fell under 500 definite operations (seed 4562: 487 definite ops); every run had at least one fault. They count as Invalid: 0.01% of runs, under the 1% allowed, leaving 9,999 valid runs.**

**0 violations, 0 inconclusive checks and 0 stuck runs found in 9,999 valid seeded runs (all 10,000 runs were Ok).** That is evidence, not proof (TEST_SPEC section 7). How sensitive the harness is: every planted bug from B01 to B12 that exists so far is caught (see `results/raft-planted-bugs.md`); B04 only by its scripted test.

Raw results: `results/m6-headline.jsonl.gz` (one JSON line per run).
