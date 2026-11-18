#!/usr/bin/env bash
# Every planted bug must be caught (TEST_SPEC section 5).
#
# WAL-level bugs are caught by the WAL's own tests: with the bug on, those
# tests must FAIL. Raft-level bugs are caught by the simulator: with the bug
# on, TestPlantedBugs runs seeds until an invariant fails, and it must PASS.
set -u
cd "$(dirname "$0")/.."
status=0

expect_test_failure() { # bug package test-pattern
  if QUORUM_BUGS="$1" go test -tags quorum_bugs -count=1 -run "$3" "$2" >/dev/null 2>&1; then
    echo "$1: NOT caught ($2 $3 still passes)"; status=1
  else
    echo "$1: caught ($2 $3 fails with the bug on)"
  fi
}

expect_test_failure B15 ./internal/wal/ 'TestBadChecksumInLastRecordIsDropped|TestCorruptionInOlderSegment'
# B04 is rarely hit by random schedules; the scripted Raft paper Figure 8
# test must catch it (TEST_SPEC allows "scripted only" for B04).
expect_test_failure B04 ./internal/raft/ 'TestFigure8'
# B12 is also checked by a scripted ReadIndex test, since random seeds need
# hundreds of runs to hit a stale read from a brand-new leader.
expect_test_failure B12 ./internal/raft/ 'TestReadIndex'
expect_test_failure B11 ./internal/kv/ 'TestSnapshotRestore'
# B14 shows only when a crash lands after the WAL segments are deleted but
# before the CURRENT rename reaches disk: the exhaustive Open crash test hits
# that point, and the random crash model hits it at seed 1.
expect_test_failure B14 ./internal/lsm/ 'TestCrashDuringOpen'
expect_test_failure B14 ./internal/lsm/ 'TestCrashModelFlushing'
# B13 needs a tombstone compacted above an older copy of its key.
expect_test_failure B13 ./internal/lsm/ 'TestNoResurrection'
expect_test_failure B13 ./internal/lsm/ 'TestCrashModelCompaction'

out=$(go test -tags quorum_bugs -count=1 -run TestPlantedBugs -v ./internal/raftsim/ 2>&1) || status=1
echo "$out" | grep -E 'caught|^(ok|FAIL|---)'

exit $status
