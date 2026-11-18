package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/jsm05/quorum/internal/bugs"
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

func (o Options) withDefaults() Options {
	if o.SegmentSize <= 0 {
		o.SegmentSize = 4 << 20
	}
	if o.MaxRecord <= 0 {
		o.MaxRecord = 16 << 20
	}
	return o
}

// Replay is what Open found on disk.
type Replay struct {
	Records   []Record
	TornBytes int64 // bytes cut from the tail of the last segment
}

// WAL is an open log. It is not safe for use from several goroutines.
type WAL struct {
	fs       vfs.FS
	dir      string
	opts     Options
	segments []uint64 // on disk, oldest first; the last one is current
	f        vfs.File // the current segment, open for appending
	size     int64    // bytes in the current segment
	buf      []byte   // reused encoding buffer
}

const headerSize = 9 // length u32 + crc32c u32 + type u8

// HeaderSize is the framing overhead of one record, in bytes.
const HeaderSize = headerSize

var crcTable = crc32.MakeTable(crc32.Castagnoli)

const segmentSuffix = ".wal"

// segmentName returns the file name of segment seq. Fixed-width hex keeps
// names in numeric order when sorted as strings.
func segmentName(seq uint64) string { return fmt.Sprintf("%016x%s", seq, segmentSuffix) }

func parseSegmentName(name string) (uint64, bool) {
	hex, ok := strings.CutSuffix(name, segmentSuffix)
	if !ok || len(hex) != 16 {
		return 0, false
	}
	seq, err := strconv.ParseUint(hex, 16, 64)
	return seq, err == nil
}

// appendRecord encodes r onto buf.
func appendRecord(buf []byte, r Record) []byte {
	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(r.Data)))
	hdr[8] = byte(r.Type)
	crc := crc32.Update(0, crcTable, hdr[8:9])
	crc = crc32.Update(crc, crcTable, r.Data)
	binary.LittleEndian.PutUint32(hdr[4:8], crc)
	buf = append(buf, hdr[:]...)
	return append(buf, r.Data...)
}

// EncodeRecord appends r in the WAL's on-disk framing (length, CRC32C,
// type, payload). The LSM manifest uses the same framing.
func EncodeRecord(buf []byte, r Record) []byte { return appendRecord(buf, r) }

// DecodeRecord reads one framed record from the start of b. It returns the
// record, its encoded length, and false if b does not start with a whole,
// valid record.
func DecodeRecord(b []byte, maxRecord int) (Record, int, bool) { return decodeRecord(b, maxRecord) }

// decodeRecord reads one record from the start of b. It returns the record,
// its encoded length, and false if b does not start with a whole, valid
// record.
func decodeRecord(b []byte, maxRecord int) (Record, int, bool) {
	if len(b) < headerSize {
		return Record{}, 0, false
	}
	n := int(binary.LittleEndian.Uint32(b[0:4]))
	typ := RecordType(b[8])
	if n > maxRecord || typ == 0 || typ > maxType || len(b) < headerSize+n {
		return Record{}, 0, false
	}
	payload := b[headerSize : headerSize+n]
	want := binary.LittleEndian.Uint32(b[4:8])
	got := crc32.Update(crc32.Update(0, crcTable, b[8:9]), crcTable, payload)
	if got != want && !bugs.On(bugs.B15) { // B15: trust records with a bad checksum
		return Record{}, 0, false
	}
	return Record{Type: typ, Data: slices.Clone(payload)}, headerSize + n, true
}

// Open replays every segment in dir and returns a WAL ready for appending.
func Open(fs vfs.FS, dir string, opts Options) (*WAL, Replay, error) {
	w := &WAL{fs: fs, dir: dir, opts: opts.withDefaults()}
	if err := fs.MkdirAll(dir); err != nil {
		return nil, Replay{}, fmt.Errorf("wal: mkdir %s: %w", dir, err)
	}
	names, err := fs.List(dir)
	if err != nil {
		return nil, Replay{}, fmt.Errorf("wal: list %s: %w", dir, err)
	}
	for _, n := range names {
		if seq, ok := parseSegmentName(n); ok {
			w.segments = append(w.segments, seq)
		}
	}
	slices.Sort(w.segments)

	if len(w.segments) == 0 {
		if err := w.createSegment(1); err != nil {
			return nil, Replay{}, err
		}
		return w, Replay{}, nil
	}

	var rp Replay
	for i, seq := range w.segments {
		last := i == len(w.segments)-1
		torn, err := w.replaySegment(seq, last, &rp)
		if err != nil {
			return nil, Replay{}, err
		}
		rp.TornBytes += torn
	}

	cur := w.segments[len(w.segments)-1]
	f, err := fs.OpenAppend(w.segPath(cur))
	if err != nil {
		return nil, Replay{}, fmt.Errorf("wal: open segment %d: %w", cur, err)
	}
	if w.size, err = f.Size(); err != nil {
		return nil, Replay{}, err
	}
	w.f = f
	return w, rp, nil
}

func (w *WAL) segPath(seq uint64) string { return path.Join(w.dir, segmentName(seq)) }

// replaySegment reads one segment's records into rp. For the last segment,
// a bad tail is cut off and its length returned.
func (w *WAL) replaySegment(seq uint64, last bool, rp *Replay) (int64, error) {
	data, err := w.readAll(seq)
	if err != nil {
		return 0, err
	}
	off := 0
	for off < len(data) {
		r, n, ok := decodeRecord(data[off:], w.opts.MaxRecord)
		if !ok {
			if !last {
				return 0, fmt.Errorf("%w: segment %d offset %d", ErrCorrupt, seq, off)
			}
			// Torn write at the tail: cut it off durably, so the next append
			// does not land after garbage.
			if err := w.truncate(seq, int64(off)); err != nil {
				return 0, err
			}
			return int64(len(data) - off), nil
		}
		r.Segment = seq
		rp.Records = append(rp.Records, r)
		off += n
	}
	return 0, nil
}

func (w *WAL) readAll(seq uint64) ([]byte, error) {
	f, err := w.fs.Open(w.segPath(seq))
	if err != nil {
		return nil, fmt.Errorf("wal: open segment %d: %w", seq, err)
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	data := make([]byte, size)
	if size > 0 {
		if _, err := f.ReadAt(data, 0); err != nil {
			return nil, fmt.Errorf("wal: read segment %d: %w", seq, err)
		}
	}
	return data, nil
}

func (w *WAL) truncate(seq uint64, size int64) error {
	f, err := w.fs.OpenAppend(w.segPath(seq))
	if err != nil {
		return err
	}
	if err := f.Truncate(size); err != nil {
		f.Close()
		return fmt.Errorf("wal: truncate segment %d: %w", seq, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("wal: sync segment %d: %w", seq, err)
	}
	return f.Close()
}

// createSegment starts segment seq and makes its name durable.
func (w *WAL) createSegment(seq uint64) error {
	f, err := w.fs.Create(w.segPath(seq))
	if err != nil {
		return fmt.Errorf("wal: create segment %d: %w", seq, err)
	}
	if err := w.fs.SyncDir(w.dir); err != nil {
		f.Close()
		return fmt.Errorf("wal: sync dir: %w", err)
	}
	w.f = f
	w.size = 0
	w.segments = append(w.segments, seq)
	return nil
}

// Append writes records to the current segment. They are not durable until
// Sync. It returns the segment they went into.
func (w *WAL) Append(recs ...Record) (uint64, error) {
	w.buf = w.buf[:0]
	for _, r := range recs {
		w.buf = appendRecord(w.buf, r)
	}
	if w.size > 0 && w.size+int64(len(w.buf)) > w.opts.SegmentSize {
		if err := w.rotate(); err != nil {
			return 0, err
		}
	}
	// One Write call per batch: a crash can tear the batch, but replay then
	// keeps only the whole records at its start.
	if _, err := w.f.Write(w.buf); err != nil {
		return 0, fmt.Errorf("wal: append: %w", err)
	}
	w.size += int64(len(w.buf))
	return w.segments[len(w.segments)-1], nil
}

// rotate syncs and closes the current segment and starts the next one.
// Syncing first matters: otherwise a crash could keep the new segment and
// lose the end of the old one, leaving a hole in the middle of the log.
func (w *WAL) rotate() error {
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("wal: sync before rotate: %w", err)
	}
	if err := w.f.Close(); err != nil {
		return err
	}
	return w.createSegment(w.segments[len(w.segments)-1] + 1)
}

// Rotate syncs the current segment and starts a new one, returning its
// number. The node uses it after a snapshot: it writes what must survive
// into the new segment, then removes everything before it.
func (w *WAL) Rotate() (uint64, error) {
	if err := w.rotate(); err != nil {
		return 0, err
	}
	return w.segments[len(w.segments)-1], nil
}

// Sync makes every appended record durable.
func (w *WAL) Sync() error {
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("wal: sync: %w", err)
	}
	return nil
}

// Segments returns the segment numbers on disk, oldest first.
func (w *WAL) Segments() []uint64 { return slices.Clone(w.segments) }

// RemoveBefore deletes every segment numbered below seq, never the current
// one.
func (w *WAL) RemoveBefore(seq uint64) error {
	cur := w.segments[len(w.segments)-1]
	kept := w.segments[:0]
	removed := false
	for _, s := range w.segments {
		if s < seq && s != cur {
			if err := w.fs.Remove(w.segPath(s)); err != nil {
				return fmt.Errorf("wal: remove segment %d: %w", s, err)
			}
			removed = true
			continue
		}
		kept = append(kept, s)
	}
	w.segments = kept
	if removed {
		return w.fs.SyncDir(w.dir)
	}
	return nil
}

// Close closes the current segment.
func (w *WAL) Close() error { return w.f.Close() }
