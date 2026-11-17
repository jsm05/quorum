package node

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/jsm05/quorum/internal/raft"
	"github.com/jsm05/quorum/internal/wal"
)

// errBadRecord means a WAL record decoded to nonsense. The WAL's checksum
// passed, so this is a bug or a version mismatch, never a torn write.
var errBadRecord = errors.New("node: malformed WAL record")

// Entry record: index u64 | term u64 | type u8 | data
func encodeEntry(e raft.Entry) []byte {
	b := make([]byte, 17, 17+len(e.Data))
	binary.LittleEndian.PutUint64(b[0:8], e.Index)
	binary.LittleEndian.PutUint64(b[8:16], e.Term)
	b[16] = byte(e.Type)
	return append(b, e.Data...)
}

func decodeEntry(b []byte) (raft.Entry, error) {
	if len(b) < 17 {
		return raft.Entry{}, fmt.Errorf("%w: entry of %d bytes", errBadRecord, len(b))
	}
	e := raft.Entry{
		Index: binary.LittleEndian.Uint64(b[0:8]),
		Term:  binary.LittleEndian.Uint64(b[8:16]),
		Type:  raft.EntryType(b[16]),
	}
	if len(b) > 17 {
		e.Data = append([]byte(nil), b[17:]...)
	}
	return e, nil
}

// HardState record: term u64 | vote i64 | commit u64
func encodeHardState(hs raft.HardState) []byte {
	b := make([]byte, 24)
	binary.LittleEndian.PutUint64(b[0:8], hs.Term)
	binary.LittleEndian.PutUint64(b[8:16], uint64(int64(hs.Vote)))
	binary.LittleEndian.PutUint64(b[16:24], hs.Commit)
	return b
}

func decodeHardState(b []byte) (raft.HardState, error) {
	if len(b) != 24 {
		return raft.HardState{}, fmt.Errorf("%w: hard state of %d bytes", errBadRecord, len(b))
	}
	return raft.HardState{
		Term:   binary.LittleEndian.Uint64(b[0:8]),
		Vote:   raft.ID(int64(binary.LittleEndian.Uint64(b[8:16]))),
		Commit: binary.LittleEndian.Uint64(b[16:24]),
	}, nil
}

// ErrLogGap means the log on disk does not reach back to the snapshot: some
// entries between the snapshot and the first logged entry are missing
// (INV-12). The node refuses to start.
var ErrLogGap = errors.New("node: log does not reach back to the snapshot (INV-12)")

// rebuild turns replayed WAL records into Raft's persisted state, given the
// snapshot the state machine was restored from (zero if none).
//
// Records are applied in order. An entry at index i replaces whatever was at
// i and drops everything after it, because a follower only ever rewrites its
// log from a conflict point onwards (etcd uses the same rule). An entry that
// jumps forward past a gap is only allowed if the snapshot covers the gap:
// that happens after installing a leader's snapshot. The last hard state
// wins. Entries up to the snapshot index are dropped; if the log disagrees
// with the snapshot at its index, the whole log is dropped.
func rebuild(recs []wal.Record, snap raft.SnapshotMeta) (raft.HardState, []raft.Entry, error) {
	hs := raft.HardState{Vote: raft.None}
	var log []raft.Entry
	var base uint64 // log[0] has index base+1
	started := false
	for _, r := range recs {
		switch r.Type {
		case wal.TypeEntry:
			e, err := decodeEntry(r.Data)
			if err != nil {
				return hs, nil, err
			}
			switch {
			case e.Index == 0:
				return hs, nil, fmt.Errorf("%w: entry with index 0", errBadRecord)
			case !started || e.Index <= base || e.Index > base+uint64(len(log))+1:
				// First entry, or a jump: start the log over from here.
				if started && e.Index > base+uint64(len(log))+1 && e.Index > snap.Index+1 {
					return hs, nil, fmt.Errorf("%w: entry %d after a log ending at %d, snapshot at %d", ErrLogGap, e.Index, base+uint64(len(log)), snap.Index)
				}
				base, log, started = e.Index-1, []raft.Entry{e}, true
			default:
				log = append(log[:e.Index-base-1], e)
			}
		case wal.TypeHardState:
			h, err := decodeHardState(r.Data)
			if err != nil {
				return hs, nil, err
			}
			hs = h
		}
	}
	// Keep only what comes after the snapshot.
	if started && base > snap.Index {
		return hs, nil, fmt.Errorf("%w: log starts at %d, snapshot at %d", ErrLogGap, base+1, snap.Index)
	}
	var after []raft.Entry
	if started && snap.Index >= base {
		if k := snap.Index - base; k <= uint64(len(log)) {
			matches := snap.Index == 0 || (k >= 1 && log[k-1].Term == snap.Term)
			if snap.Index == base || matches {
				after = log[k:]
			}
		}
	}
	last := snap.Index + uint64(len(after))
	hs.Commit = min(hs.Commit, last)
	return hs, after, nil
}
