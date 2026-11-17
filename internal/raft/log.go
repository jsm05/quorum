package raft

// raftLog holds the entries in memory.
//
// entries[0] is a dummy standing for the last entry covered by the latest
// snapshot (index offset, with its term), so "the entry before the first
// one" always has a known term. With no snapshot, offset is 0 and the dummy
// is index 0, term 0. Real entries are offset+1 .. lastIndex.
type raftLog struct {
	offset  uint64
	entries []Entry
}

func newLog(snapIndex, snapTerm uint64, persisted []Entry) *raftLog {
	l := &raftLog{offset: snapIndex, entries: []Entry{{Index: snapIndex, Term: snapTerm}}}
	for i, e := range persisted {
		if e.Index != snapIndex+uint64(i)+1 {
			panic("raft: persisted log does not follow on from the snapshot")
		}
		l.entries = append(l.entries, e)
	}
	return l
}

func (l *raftLog) firstIndex() uint64 { return l.offset + 1 }
func (l *raftLog) lastIndex() uint64  { return l.offset + uint64(len(l.entries)-1) }
func (l *raftLog) lastTerm() uint64   { return l.entries[len(l.entries)-1].Term }

// term returns the term of the entry at i, or 0 if it is compacted away or
// beyond the end. The snapshot's own index still has a known term.
func (l *raftLog) term(i uint64) uint64 {
	if i < l.offset || i > l.lastIndex() {
		return 0
	}
	return l.entries[i-l.offset].Term
}

// slice returns entries [lo, hi). lo must be above the snapshot index. The
// result must not be modified.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo >= hi {
		return nil
	}
	if lo <= l.offset {
		panic("raft: slice into the compacted part of the log")
	}
	return l.entries[lo-l.offset : hi-l.offset]
}

// isUpToDate reports whether a log ending at (index, term) is at least as
// up-to-date as this one (paper section 5.4.1): a later last term wins; with
// equal last terms, the longer log wins.
func (l *raftLog) isUpToDate(index, term uint64) bool {
	return term > l.lastTerm() || (term == l.lastTerm() && index >= l.lastIndex())
}

// truncate drops every entry from index i onwards.
func (l *raftLog) truncate(i uint64) { l.entries = l.entries[:i-l.offset] }

// append adds entries at the end. They must follow on from lastIndex.
func (l *raftLog) append(es ...Entry) {
	for _, e := range es {
		if e.Index != l.lastIndex()+1 {
			panic("raft: appending a non-contiguous entry")
		}
		l.entries = append(l.entries, e)
	}
}

// set overwrites the entry at index i in place (planted bug B08 only).
func (l *raftLog) set(e Entry) { l.entries[e.Index-l.offset] = e }

// lastIndexOfTerm returns the index of the last entry with term t, or 0.
func (l *raftLog) lastIndexOfTerm(t uint64) uint64 {
	for i := l.lastIndex(); i > l.offset; i-- {
		if l.term(i) == t {
			return i
		}
	}
	return 0
}

// firstIndexOfRun returns the first index of the run of same-term entries
// that contains index i.
func (l *raftLog) firstIndexOfRun(i uint64) uint64 {
	t := l.term(i)
	for i > l.offset+1 && l.term(i-1) == t {
		i--
	}
	return i
}

// compact drops entries up to and including i. Entry i becomes the dummy.
func (l *raftLog) compact(i uint64) {
	if i <= l.offset {
		return
	}
	if i > l.lastIndex() {
		panic("raft: compacting past the end of the log")
	}
	kept := make([]Entry, 0, l.lastIndex()-i+1)
	kept = append(kept, Entry{Index: i, Term: l.term(i)})
	kept = append(kept, l.entries[i-l.offset+1:]...)
	l.entries, l.offset = kept, i
}

// reset replaces the whole log with an empty one starting after a snapshot.
func (l *raftLog) reset(index, term uint64) {
	l.offset = index
	l.entries = []Entry{{Index: index, Term: term}}
}
