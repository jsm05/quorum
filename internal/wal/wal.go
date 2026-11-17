package wal

import (
	"errors"

	"github.com/jsm05/quorum/internal/vfs"
)

// RecordType says what a record holds. The WAL does not interpret payloads.
type RecordType uint8

const (
	TypeEntry          RecordType = 1 // a Raft log entry
	TypeHardState      RecordType = 2 // Raft term, vote and commit
	TypeSnapshotMarker RecordType = 3 // reserved for M6
	maxType                       = TypeSnapshotMarker
)

// Record is one entry in the log.
type Record struct {
	Type RecordType
	Data []byte
	// Segment is the segment the record was read from. Set by Open, ignored
	// by Append.
	Segment uint64
}

// ErrCorrupt means a record before the last segment's tail failed its
// checksum or framing.
var ErrCorrupt = errors.New("wal: corrupt record")

// Options tunes a WAL. Zero values mean the defaults.
type Options struct {
	SegmentSize int64 // start a new segment past this many bytes (default 4 MiB)
	MaxRecord   int   // largest payload accepted on replay (default 16 MiB)
}

// Replay is what Open found on disk.
type Replay struct {
	Records   []Record
	TornBytes int64 // bytes cut from the tail of the last segment
}

// WAL is an open log.
type WAL struct{}

// Open replays every segment in dir and returns a WAL ready for appending.
func Open(fs vfs.FS, dir string, opts Options) (*WAL, Replay, error) {
	panic("not implemented")
}

// Append writes records to the current segment. They are not durable until
// Sync. It returns the segment they went into.
func (w *WAL) Append(recs ...Record) (uint64, error) { panic("not implemented") }

// Sync makes every appended record durable.
func (w *WAL) Sync() error { panic("not implemented") }

// Segments returns the segment numbers on disk, oldest first.
func (w *WAL) Segments() []uint64 { panic("not implemented") }

// RemoveBefore deletes every segment numbered below seq, never the current
// one.
func (w *WAL) RemoveBefore(seq uint64) error { panic("not implemented") }

// Close closes the current segment.
func (w *WAL) Close() error { panic("not implemented") }

const headerSize = 9 // length u32 + crc32c u32 + type u8

func segmentName(seq uint64) string { panic("not implemented") }

func appendRecord(buf []byte, r Record) []byte { panic("not implemented") }
