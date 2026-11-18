# Storage planted bugs

Code commit: `332e714`. Regenerate with `make bugs`.

Storage bugs are caught by the storage packages' own tests: with the bug on, the named tests must fail.

| Bug | What it does | Caught | Caught by | First failure |
|---|---|---|---|---|
| B14 | no directory fsync after renaming `CURRENT` | yes | `lsm.TestCrashDuringOpen` (crash point 22 of 23), `lsm.TestCrashModelFlushing` (seed 1) | recovered state differs from the model (20 vs 21 keys) |
| B15 | WAL trusts records with a bad checksum | yes | `wal.TestBadChecksumInLastRecordIsDropped`, `wal.TestCorruptionInOlderSegment` | corrupt record accepted (got 5 records, want 4) |

B13 (compaction drops a tombstone above the bottom level) arrives with M9.
