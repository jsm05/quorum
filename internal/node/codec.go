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

// rebuild turns replayed WAL records into Raft's persisted state.
//
// Records are applied in order. An entry at index i replaces whatever was at
// i and drops everything after it, because a follower only ever rewrites its
// log from a conflict point onwards (etcd uses the same rule). The last hard
// state wins.
func rebuild(recs []wal.Record) (raft.HardState, []raft.Entry, error) {
	hs := raft.HardState{Vote: raft.None}
	var log []raft.Entry
	for _, r := range recs {
		switch r.Type {
		case wal.TypeEntry:
			e, err := decodeEntry(r.Data)
			if err != nil {
				return hs, nil, err
			}
			if e.Index == 0 || e.Index > uint64(len(log))+1 {
				return hs, nil, fmt.Errorf("%w: entry %d after a log of %d", errBadRecord, e.Index, len(log))
			}
			log = append(log[:e.Index-1], e)
		case wal.TypeHardState:
			h, err := decodeHardState(r.Data)
			if err != nil {
				return hs, nil, err
			}
			hs = h
		}
	}
	hs.Commit = min(hs.Commit, uint64(len(log)))
	return hs, log, nil
}
