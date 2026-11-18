package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"

	"github.com/jsm05/quorum/internal/vfs"
	"github.com/jsm05/quorum/internal/wal"
)

// Options tunes the engine. Zero values mean the defaults.
type Options struct {
	MemtableSize int  // flush the memtable past this many bytes [4 MiB]
	NoSync       bool // do not fsync the WAL on every batch
	WAL          wal.Options

	L0CompactionTrigger int   // compact L0 at this many files [4]
	L0StopWrites        int   // refuse writes at this many L0 files [12]
	BaseLevelSize       int64 // target size of L1; each deeper level is 10x [10 MiB]
	TableSize           int64 // target size of a compaction output table [2 MiB]
	ManualMaintenance   bool  // do not compact inside Apply; the caller runs MaintenanceStep
}

// DB is an open engine. It is not safe for use from several goroutines.
//
// On disk, in dir:
//
//	wal/             WAL segments for the current memtable
//	000007.sst       tables
//	MANIFEST-000009  the live manifest
//	CURRENT          "MANIFEST-000009\n"
type DB struct {
	fs   vfs.FS
	dir  string
	opts Options
	wal  *wal.WAL
	mem  *skiplist
	seq  uint64 // last sequence number used

	tables      []*tableFile // L0, oldest first
	levels      [numLevels][]*tableFile
	manifest    vfs.File
	manifestNum uint64
	nextFile    uint64 // next number for a table or manifest
	logNumber   uint64 // WAL segments below this are already in tables

	closed bool
	failed error // a write failed part way; the DB refuses further writes

	flushes int // memtable flushes completed since Open (tests read it)
}

// tableFile is one live table.
type tableFile struct {
	num  uint64
	info tableInfo
	t    *table
}

func (db *DB) path(name string) string { return path.Join(db.dir, name) }

// Open opens (or creates) the engine in dir. Recovery:
//
//  1. Read CURRENT and replay the manifest: the live tables.
//  2. Replay WAL segments not yet in a table into a memtable.
//  3. Flush that memtable to a table, start a new WAL segment, write a new
//     manifest naming everything, and switch CURRENT to it.
//  4. Delete old WAL segments, the old manifest, and files no manifest
//     names (left by a crash part way through a flush or an earlier Open).
func Open(fsys vfs.FS, dir string, opts Options) (*DB, error) {
	if opts.MemtableSize <= 0 {
		opts.MemtableSize = 4 << 20
	}
	db := &DB{fs: fsys, dir: dir, opts: opts, mem: newSkiplist(1), nextFile: 1}
	if err := db.open(); err != nil {
		db.closeFiles()
		return nil, err
	}
	return db, nil
}

func (db *DB) open() error {
	if err := db.fs.MkdirAll(db.dir); err != nil {
		return err
	}
	names, err := db.fs.List(db.dir)
	if err != nil {
		return err
	}

	// 1. The manifest.
	st := manifestState{tables: map[uint64]tableMeta{}, nextFile: 1}
	if slices.Contains(names, currentName) {
		num, err := readCurrent(db.fs, db.dir)
		if err != nil {
			return err
		}
		if st, err = replayManifest(db.fs, db.dir, num); err != nil {
			return err
		}
	} else {
		// No CURRENT. Before the first CURRENT is durable there are no
		// tables, so all data is still in the WAL and this is a new DB.
		// With tables present, starting empty would silently lose them.
		for _, n := range names {
			if k, _ := parseName(n); k == kindTable {
				return fmt.Errorf("%w: CURRENT is missing but %s exists", ErrCorrupt, n)
			}
		}
	}
	db.nextFile, db.logNumber, db.seq = st.nextFile, st.logNumber, st.lastSeq
	nums := make([]uint64, 0, len(st.tables))
	for num := range st.tables {
		nums = append(nums, num)
	}
	slices.Sort(nums) // file numbers grow, so this is oldest first
	for _, num := range nums {
		t, err := openTable(db.fs, db.path(tableName(num)))
		if err != nil {
			return fmt.Errorf("lsm: table %d named in the manifest: %w", num, err)
		}
		m := st.tables[num]
		db.tables = append(db.tables, &tableFile{num: num, t: t,
			info: tableInfo{Size: int64(m.size), Smallest: m.smallest, Largest: m.largest}})
	}

	// 2. The WAL.
	w, rp, err := wal.Open(db.fs, db.path("wal"), db.opts.WAL)
	if err != nil {
		return fmt.Errorf("lsm: open wal: %w", err)
	}
	db.wal = w
	for _, r := range rp.Records {
		if r.Segment < db.logNumber {
			continue // already in a table; its removal was not durable yet
		}
		seq, ops, err := decodeBatch(r.Data)
		if err != nil {
			return err // the checksum passed, so this is not a torn write
		}
		db.insert(seq, ops)
	}

	// 3. Flush what the WAL held, then a fresh manifest and CURRENT.
	if db.mem.count > 0 {
		tf, err := db.writeTable(db.mem)
		if err != nil {
			return err
		}
		db.tables = append(db.tables, tf)
		db.mem = newSkiplist(1)
	}
	seg, err := db.wal.Rotate()
	if err != nil {
		return err
	}
	db.logNumber = seg
	db.manifestNum = db.nextFile
	db.nextFile++
	snap := versionEdit{logNumber: db.logNumber, nextFile: db.nextFile, lastSeq: db.seq}
	for _, tf := range db.tables {
		snap.added = append(snap.added, tf.meta())
	}
	if db.manifest, err = db.fs.Create(db.path(manifestName(db.manifestNum))); err != nil {
		return err
	}
	if err := appendEdit(db.manifest, snap); err != nil {
		return err
	}
	if err := db.fs.SyncDir(db.dir); err != nil { // the manifest's name, before CURRENT names it
		return err
	}
	if err := setCurrent(db.fs, db.dir, db.manifestNum); err != nil {
		return err
	}

	// 4. Clean up. None of this needs to be durable: if a removal is
	// undone by a crash, the next Open removes the file again.
	if err := db.wal.RemoveBefore(seg); err != nil {
		return err
	}
	return db.removeObsolete()
}

// removeObsolete deletes tables and manifests the live state does not name,
// and a leftover CURRENT.tmp. Other files are not ours and are left alone.
func (db *DB) removeObsolete() error {
	names, err := db.fs.List(db.dir)
	if err != nil {
		return err
	}
	live := map[uint64]bool{}
	for _, tf := range db.tables {
		live[tf.num] = true
	}
	for _, n := range names {
		kind, num := parseName(n)
		if kind == kindTemp || kind == kindManifest && num != db.manifestNum || kind == kindTable && !live[num] {
			if err := db.fs.Remove(db.path(n)); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

func (tf *tableFile) meta() tableMeta {
	return tableMeta{level: 0, num: tf.num, size: uint64(tf.info.Size), smallest: tf.info.Smallest, largest: tf.info.Largest}
}

// writeTable writes every version in mem to a new table file and makes it
// durable: file contents, then its directory entry.
func (db *DB) writeTable(mem *skiplist) (*tableFile, error) {
	num := db.nextFile
	db.nextFile++
	name := db.path(tableName(num))
	f, err := db.fs.Create(name)
	if err != nil {
		return nil, err
	}
	w := newTableWriter(f, defaultBloomK, defaultBlock)
	for it := mem.iter(); it.valid(); it.next() {
		if err := w.add(it.key(), it.value()); err != nil {
			f.Close()
			return nil, err
		}
	}
	info, err := w.finish()
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = db.fs.SyncDir(db.dir)
	}
	if err != nil {
		return nil, fmt.Errorf("lsm: write table %d: %w", num, err)
	}
	t, err := openTable(db.fs, name)
	if err != nil {
		return nil, err
	}
	return &tableFile{num: num, info: info, t: t}, nil
}

// Flush writes the memtable to a new L0 table. The order is what makes it
// crash safe:
//
//  1. start a new WAL segment (later writes go there)
//  2. write the table, fsync it, fsync the directory
//  3. append a manifest edit naming the table and the new WAL start; fsync
//  4. only now delete the old WAL segments
//
// A crash before 3 leaves an unnamed table (deleted on Open) and the WAL
// still holding the data. A crash after 3 leaves the table named.
func (db *DB) Flush() error {
	if db.closed {
		return ErrClosed
	}
	if db.failed != nil {
		return db.failed
	}
	if db.mem.count == 0 {
		return nil
	}
	if err := db.flush(); err != nil {
		db.failed = fmt.Errorf("lsm: flush failed, DB must be reopened: %w", err)
		return db.failed
	}
	return nil
}

func (db *DB) flush() error {
	seg, err := db.wal.Rotate()
	if err != nil {
		return err
	}
	tf, err := db.writeTable(db.mem)
	if err != nil {
		return err
	}
	edit := versionEdit{logNumber: seg, nextFile: db.nextFile, lastSeq: db.seq, added: []tableMeta{tf.meta()}}
	if err := appendEdit(db.manifest, edit); err != nil {
		tf.t.close()
		return err
	}
	db.tables = append(db.tables, tf)
	db.mem = newSkiplist(1)
	db.logNumber = seg
	db.flushes++
	return db.wal.RemoveBefore(seg)
}

// insert puts a batch's versions into the memtable, numbered from seq.
func (db *DB) insert(seq uint64, ops []batchOp) {
	for i, op := range ops {
		db.mem.insert(ikey{ukey: op.key, seq: seq + uint64(i), kind: op.kind}, op.value)
	}
	if last := seq + uint64(len(ops)) - 1; len(ops) > 0 && last > db.seq {
		db.seq = last
	}
}

// Apply writes a batch atomically: one WAL record, fsynced unless NoSync,
// then the memtable, then a flush if the memtable is full. If it returns an
// error the batch may or may not be durable, and the DB must be reopened.
func (db *DB) Apply(b *Batch) error {
	if db.closed {
		return ErrClosed
	}
	if db.failed != nil {
		return db.failed
	}
	if len(b.ops) == 0 {
		return nil
	}
	seq := db.seq + 1
	_, err := db.wal.Append(wal.Record{Type: wal.TypeEntry, Data: encodeBatch(seq, b)})
	if err == nil && !db.opts.NoSync {
		err = db.wal.Sync()
	}
	if err != nil {
		db.failed = fmt.Errorf("lsm: write failed, DB must be reopened: %w", err)
		return db.failed
	}
	db.insert(seq, b.ops)
	if db.mem.bytes >= db.opts.MemtableSize {
		return db.Flush()
	}
	return nil
}

// Get returns the newest value of key, or false if it does not exist. It
// looks in the memtable, then in tables from newest to oldest, and stops at
// the first version it finds (a tombstone means "not found").
func (db *DB) Get(key []byte) ([]byte, bool, error) {
	if db.closed {
		return nil, false, ErrClosed
	}
	it := db.mem.iter()
	it.seekGE(key)
	if it.valid() && bytes.Equal(it.key().ukey, key) {
		if it.key().kind == KindPut {
			return bytes.Clone(it.value()), true, nil
		}
		return nil, false, nil
	}
	for i := len(db.tables) - 1; i >= 0; i-- {
		v, kind, ok, err := db.tables[i].t.get(key)
		if err != nil {
			return nil, false, err
		}
		if ok {
			if kind == KindPut {
				return v, true, nil
			}
			return nil, false, nil
		}
	}
	return nil, false, nil
}

// LastSeq returns the last sequence number used.
func (db *DB) LastSeq() uint64 { return db.seq }

// Close closes the WAL, the manifest and the tables.
func (db *DB) Close() error {
	if db.closed {
		return ErrClosed
	}
	db.closed = true
	return db.closeFiles()
}

func (db *DB) closeFiles() error {
	var errs []error
	if db.wal != nil {
		errs = append(errs, db.wal.Close())
	}
	if db.manifest != nil {
		errs = append(errs, db.manifest.Close())
	}
	for _, tf := range db.tables {
		errs = append(errs, tf.t.close())
	}
	return errors.Join(errs...)
}

// NewIterator returns an iterator over live keys, positioned at the first.
func (db *DB) NewIterator() *Iterator {
	srcs := []internalIter{db.mem.iter()}
	for i := len(db.tables) - 1; i >= 0; i-- {
		srcs = append(srcs, db.tables[i].t.iter())
	}
	it := &Iterator{src: newMergeIter(srcs)}
	it.settle()
	return it
}

// internalIter walks versions in internal-key order (newest first per key).
type internalIter interface {
	valid() bool
	key() ikey
	value() []byte
	next()
	seekGE(ukey []byte)
	err() error // a read or checksum error that ended the iteration
}

// mergeIter merges several sorted sources into one sorted stream. No two
// sources hold the same internal key (sequence numbers are unique), so
// there are no ties. With a handful of sources a linear scan for the
// smallest is simpler than a heap and just as fast; M9 revisits this when
// compaction merges many tables.
type mergeIter struct {
	srcs []internalIter
	cur  int // index of the source with the smallest key, or -1
}

func newMergeIter(srcs []internalIter) *mergeIter {
	m := &mergeIter{srcs: srcs}
	m.pick()
	return m
}

func (m *mergeIter) pick() {
	m.cur = -1
	for i, s := range m.srcs {
		if s.valid() && (m.cur < 0 || compareIkey(s.key(), m.srcs[m.cur].key()) < 0) {
			m.cur = i
		}
	}
}

func (m *mergeIter) valid() bool   { return m.cur >= 0 && m.err() == nil }
func (m *mergeIter) key() ikey     { return m.srcs[m.cur].key() }
func (m *mergeIter) value() []byte { return m.srcs[m.cur].value() }

func (m *mergeIter) next() {
	m.srcs[m.cur].next()
	m.pick()
}

func (m *mergeIter) seekGE(ukey []byte) {
	for _, s := range m.srcs {
		s.seekGE(ukey)
	}
	m.pick()
}

func (m *mergeIter) err() error {
	for _, s := range m.srcs {
		if err := s.err(); err != nil {
			return err
		}
	}
	return nil
}

// Iterator walks live keys in order: for each user key it shows the newest
// version, and hides keys whose newest version is a tombstone. Check Err
// when Valid turns false.
type Iterator struct {
	src internalIter
}

// settle moves past tombstoned keys until the source sits on the newest
// version of a live key.
func (it *Iterator) settle() {
	for it.src.valid() && it.src.key().kind == KindDelete {
		it.skipKey(it.src.key().ukey)
	}
}

// skipKey moves past every version of user key u.
func (it *Iterator) skipKey(u []byte) {
	u = bytes.Clone(u)
	for it.src.valid() && bytes.Equal(it.src.key().ukey, u) {
		it.src.next()
	}
}

func (it *Iterator) Valid() bool   { return it.src.valid() }
func (it *Iterator) Key() []byte   { return it.src.key().ukey }
func (it *Iterator) Value() []byte { return it.src.value() }

// Err returns the error that stopped the iteration early, if any.
func (it *Iterator) Err() error { return it.src.err() }

// Next moves to the next live key.
func (it *Iterator) Next() {
	it.skipKey(it.src.key().ukey)
	it.settle()
}

// SeekGE moves to the first live key >= key.
func (it *Iterator) SeekGE(key []byte) {
	it.src.seekGE(key)
	it.settle()
}
