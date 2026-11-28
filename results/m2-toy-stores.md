# M2: simulator results on toy stores

Code commit: `3ad9397`. Go 1.24.7, 2-vCPU build VM (2 shared vCPUs). Default run shape: 60 s of faults, 15 s quiesce, 8 clients, 5 keys, 1 to 10 ms network delay.

## Broken primary-backup store, no faults (control)

```
$ quorum-sim --system toy-pb --profile none --seeds 1-50
system toy-pb, profile none, 3 nodes, 50 runs in 441ms (1626737 events/s)
verdicts: Ok 50, Illegal 0, Unknown 0; not healed at end: 0
operations: 132831 checked (132831 definite, 0 unknown outcome)
faults injected: 
```

## Broken primary-backup store, all faults (T2.7)

```
$ quorum-sim --system toy-pb --profile mixed --seeds 1-50
system toy-pb, profile mixed, 3 nodes, 50 runs in 776ms (772149 events/s)
verdicts: Ok 0, Illegal 50, Unknown 0; not healed at end: 0
operations: 112812 checked (112808 definite, 4 unknown outcome)
faults injected: F1:122 F2:118 F3:130 F4:140 F5:123 F6:123 F7:132 F8:117 F9:115 F10:125 F11:115 F12:123
```

## Correct single-node store, network faults (T2.8)

```
$ quorum-sim --system toy-single --profile net --seeds 1-200
system toy-single, profile net, 1 nodes, 200 runs in 1.025s (1412258 events/s)
verdicts: Ok 200, Illegal 0, Unknown 0; not healed at end: 0
operations: 334183 checked (334094 definite, 89 unknown outcome)
faults injected: F8:1153 F9:1176 F10:1180 F11:1183 F12:1200
```

## What this shows

- The broken store passes every seed when nothing goes wrong and fails every seed under faults, so the failures come from the faults, not from the harness.
- The correct store passes 200 of 200 seeds. Most timeouts end in a definite answer because retries reuse the request id and the store deduplicates.
- Both toys are easy targets. How sensitive the harness is to subtle bugs is measured later with planted bugs (TEST_SPEC section 5).
