package lsm

import (
	"encoding/binary"
	"fmt"
	"io"
	"path"
	"strconv"
	"strings"

	"github.com/jsm05/quorum/internal/bugs"
	"github.com/jsm05/quorum/internal/vfs"
	"github.com/jsm05/quorum/internal/wal"
)

// The manifest is an append-only log of version edits: which tables exist,
// which WAL segments are still needed, and the next file number. Replaying
// it from the start rebuilds the set of live tables. Records use the WAL's
// framing (length, CRC32C, type), so a torn last edit is detected and
// dropped. That is safe: nothing relies on an edit until it is fsynced.
//
// CURRENT holds the name of the live manifest. It is replaced atomically:
// write CURRENT.tmp, fsync it, rename it over CURRENT, fsync the directory.
// Every Open writes a fresh manifest holding one snapshot edit and switches
// CURRENT to it, so a torn tail is never appended to.

const (
	currentName = "CURRENT"
	maxManifest = 64 << 20
)

type tableMeta struct {
	level             int
	num               uint64
	size              uint64
	smallest, largest []byte
}

// versionEdit changes the set of live tables and the bookkeeping numbers.
type versionEdit struct {
	logNumber uint64 // WAL segments below this are in tables (0: unset)
	nextFile  uint64 // 0: unset
	lastSeq   uint64 // 0: unset
	added     []tableMeta
	deleted   []tableMeta // level and num only (M9)
}

const (
	tagLogNumber = 1
	tagNextFile  = 2
	tagLastSeq   = 3
	tagAdd       = 4
	tagDelete    = 5
)

func (e *versionEdit) encode() []byte {
	var b []byte
	num := func(tag byte, v uint64) {
		b = append(b, tag)
		b = binary.AppendUvarint(b, v)
	}
	if e.logNumber != 0 {
		num(tagLogNumber, e.logNumber)
	}
	if e.nextFile != 0 {
		num(tagNextFile, e.nextFile)
	}
	if e.lastSeq != 0 {
		num(tagLastSeq, e.lastSeq)
	}
	for _, t := range e.added {
		num(tagAdd, uint64(t.level))
		b = binary.AppendUvarint(b, t.num)
		b = binary.AppendUvarint(b, t.size)
		b = binary.AppendUvarint(b, uint64(len(t.smallest)))
		b = append(b, t.smallest...)
		b = binary.AppendUvarint(b, uint64(len(t.largest)))
		b = append(b, t.largest...)
	}
	for _, t := range e.deleted {
		num(tagDelete, uint64(t.level))
		b = binary.AppendUvarint(b, t.num)
	}
	return b
}

func decodeEdit(b []byte) (versionEdit, error) {
	var e versionEdit
	bad := fmt.Errorf("%w: malformed manifest edit", ErrCorrupt)
	uv := func() (uint64, bool) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	bs := func() ([]byte, bool) {
		l, ok := uv()
		if !ok || l > uint64(len(b)) {
			return nil, false
		}
		v := b[:l:l]
		b = b[l:]
		return v, true
	}
	for len(b) > 0 {
		tag := b[0]
		b = b[1:]
		var ok bool
		switch tag {
		case tagLogNumber:
			e.logNumber, ok = uv()
		case tagNextFile:
			e.nextFile, ok = uv()
		case tagLastSeq:
			e.lastSeq, ok = uv()
		case tagAdd:
			var t tableMeta
			var lvl uint64
			if lvl, ok = uv(); ok {
				t.level = int(lvl)
				t.num, ok = uv()
			}
			if ok {
				t.size, ok = uv()
			}
			if ok {
				t.smallest, ok = bs()
			}
			if ok {
				t.largest, ok = bs()
			}
			e.added = append(e.added, t)
		case tagDelete:
			var t tableMeta
			var lvl uint64
			if lvl, ok = uv(); ok {
				t.level = int(lvl)
				t.num, ok = uv()
			}
			e.deleted = append(e.deleted, t)
		}
		if !ok {
			return versionEdit{}, bad
		}
	}
	return e, nil
}

// manifestState is the result of replaying a manifest.
type manifestState struct {
	tables    map[uint64]tableMeta
	logNumber uint64
	nextFile  uint64
	lastSeq   uint64
}

func (s *manifestState) apply(e versionEdit) {
	if e.logNumber != 0 {
		s.logNumber = e.logNumber
	}
	if e.nextFile != 0 {
		s.nextFile = e.nextFile
	}
	if e.lastSeq != 0 {
		s.lastSeq = e.lastSeq
	}
	for _, t := range e.deleted {
		delete(s.tables, t.num)
	}
	for _, t := range e.added {
		s.tables[t.num] = t
	}
}

// ---- File names ----

func tableName(num uint64) string    { return fmt.Sprintf("%06d.sst", num) }
func manifestName(num uint64) string { return fmt.Sprintf("MANIFEST-%06d", num) }

type fileKind int

const (
	kindOther fileKind = iota
	kindTable
	kindManifest
	kindTemp
)

func parseName(name string) (fileKind, uint64) {
	digits := func(s string) (uint64, bool) {
		if s == "" || strings.Trim(s, "0123456789") != "" {
			return 0, false
		}
		n, err := strconv.ParseUint(s, 10, 64)
		return n, err == nil
	}
	if s, ok := strings.CutSuffix(name, ".sst"); ok {
		if n, ok := digits(s); ok {
			return kindTable, n
		}
	}
	if s, ok := strings.CutPrefix(name, "MANIFEST-"); ok {
		if n, ok := digits(s); ok {
			return kindManifest, n
		}
	}
	if name == currentName+".tmp" {
		return kindTemp, 0
	}
	return kindOther, 0
}

// ---- Reading ----

func readFile(fs vfs.FS, name string) ([]byte, error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	b := make([]byte, size)
	if _, err := f.ReadAt(b, 0); err != nil && err != io.EOF {
		return nil, err
	}
	return b, nil
}

// readCurrent returns the manifest number CURRENT points at.
func readCurrent(fs vfs.FS, dir string) (uint64, error) {
	b, err := readFile(fs, path.Join(dir, currentName))
	if err != nil {
		return 0, err
	}
	name, ok := strings.CutSuffix(string(b), "\n")
	kind, num := parseName(name)
	if !ok || kind != kindManifest {
		return 0, fmt.Errorf("%w: CURRENT holds %q, not a manifest name", ErrCorrupt, b)
	}
	return num, nil
}

func replayManifest(fs vfs.FS, dir string, num uint64) (manifestState, error) {
	st := manifestState{tables: map[uint64]tableMeta{}}
	name := path.Join(dir, manifestName(num))
	b, err := readFile(fs, name)
	if err != nil {
		return st, fmt.Errorf("%w: CURRENT names %s, which cannot be read: %v", ErrCorrupt, manifestName(num), err)
	}
	edits := 0
	for len(b) > 0 {
		r, n, ok := wal.DecodeRecord(b, maxManifest)
		if !ok {
			break // torn tail: never fsynced, so nothing relied on it
		}
		e, err := decodeEdit(r.Data)
		if err != nil {
			return st, fmt.Errorf("%s: %w", manifestName(num), err)
		}
		st.apply(e)
		edits++
		b = b[n:]
	}
	if edits == 0 {
		return st, fmt.Errorf("%w: %s has no complete edit", ErrCorrupt, manifestName(num))
	}
	return st, nil
}

// ---- Writing ----

func appendEdit(f vfs.File, e versionEdit) error {
	if _, err := f.Write(wal.EncodeRecord(nil, wal.Record{Type: wal.TypeEntry, Data: e.encode()})); err != nil {
		return err
	}
	return f.Sync()
}

// setCurrent points CURRENT at manifest num, atomically and durably.
func setCurrent(fs vfs.FS, dir string, num uint64) error {
	tmp := path.Join(dir, currentName+".tmp")
	f, err := fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write([]byte(manifestName(num) + "\n")); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fs.Rename(tmp, path.Join(dir, currentName)); err != nil {
		return err
	}
	// The rename lives in the directory, not in either file: until the
	// directory is fsynced a crash can bring back the old CURRENT. Open
	// deletes the old WAL segments next, so skipping this loses data.
	if bugs.On(bugs.B14) { // B14: no directory fsync after renaming CURRENT
		return nil
	}
	return fs.SyncDir(dir)
}
