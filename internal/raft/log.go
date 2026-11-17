package raft

// raftLog holds the entries in memory. entries[0] is a dummy at index 0,
// term 0, so that "the entry before index 1" always exists.
type raftLog struct {
	entries []Entry
}

func newLog(persisted []Entry) *raftLog {
	l := &raftLog{entries: []Entry{{}}}
	for i, e := range persisted {
		if e.Index != uint64(i+1) {
			panic("raft: persisted log is not contiguous from index 1")
		}
		l.entries = append(l.entries, e)
	}
	return l
}

func (l *raftLog) lastIndex() uint64 { return uint64(len(l.entries) - 1) }
func (l *raftLog) lastTerm() uint64  { return l.entries[len(l.entries)-1].Term }

// term returns the term of the entry at i, or 0 if there is none.
func (l *raftLog) term(i uint64) uint64 {
	if i > l.lastIndex() {
		return 0
	}
	return l.entries[i].Term
}

// slice returns entries [lo, hi). The result must not be modified.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo >= hi {
		return nil
	}
	return l.entries[lo:hi]
}

// isUpToDate reports whether a log ending at (index, term) is at least as
// up-to-date as this one (paper section 5.4.1): a later last term wins; with
// equal last terms, the longer log wins.
func (l *raftLog) isUpToDate(index, term uint64) bool {
	return term > l.lastTerm() || (term == l.lastTerm() && index >= l.lastIndex())
}

// truncate drops every entry from index i onwards.
func (l *raftLog) truncate(i uint64) { l.entries = l.entries[:i] }

// append adds entries at the end. They must follow on from lastIndex.
func (l *raftLog) append(es ...Entry) {
	for _, e := range es {
		if e.Index != l.lastIndex()+1 {
			panic("raft: appending a non-contiguous entry")
		}
		l.entries = append(l.entries, e)
	}
}

// lastIndexOfTerm returns the index of the last entry with term t, or 0.
func (l *raftLog) lastIndexOfTerm(t uint64) uint64 {
	for i := l.lastIndex(); i > 0; i-- {
		if l.entries[i].Term == t {
			return i
		}
	}
	return 0
}

// firstIndexOfRun returns the first index of the run of same-term entries
// that contains index i.
func (l *raftLog) firstIndexOfRun(i uint64) uint64 {
	t := l.term(i)
	for i > 1 && l.term(i-1) == t {
		i--
	}
	return i
}
