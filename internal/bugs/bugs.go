// Package bugs holds the planted-bug switches (TEST_SPEC section 5).
//
// Each planted bug is a known way to break Quorum, guarded by
//
//	if bugs.On(bugs.B05) { ...the wrong behaviour... }
//
// In a normal build On always returns false, and the compiler drops the
// wrong branch entirely. Only a build with the tag quorum_bugs can turn a
// bug on, through the QUORUM_BUGS environment variable:
//
//	QUORUM_BUGS=B05 go test -tags quorum_bugs ./internal/raftsim/
//
// The harness must catch every planted bug. If it cannot, the "0 violations"
// headline is worth less, and the README says so.
package bugs

// ID names one planted bug.
type ID string

const (
	B01 ID = "B01" // leader answers reads without confirming leadership
	B02 ID = "B02" // followers answer reads
	B03 ID = "B03" // leader acknowledges a write before it commits
	B04 ID = "B04" // leader commits old-term entries by counting replicas (Raft paper Figure 8)
	B05 ID = "B05" // vote sent before the vote is persisted
	B06 ID = "B06" // follower acknowledges entries before they are persisted
	B07 ID = "B07" // vote granted without the log up-to-date check
	B08 ID = "B08" // conflicting log suffix not truncated
	B09 ID = "B09" // session deduplication disabled
	B10 ID = "B10" // condition evaluated at propose time on the leader
	B11 ID = "B11" // session table left out of snapshots
	B12 ID = "B12" // ReadIndex served before the leader commits in its term
	B13 ID = "B13" // compaction drops a tombstone above the bottom level
	B14 ID = "B14" // no directory fsync after renaming CURRENT
	B15 ID = "B15" // WAL replay continues past a bad checksum
)
