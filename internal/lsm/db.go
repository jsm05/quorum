package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"sort"

	"github.com/jsm05/quorum/internal/vfs"
	"github.com/jsm05/quorum/internal/wal"
)

// Options tunes the engine. Zero values mean the defaults.
type Options struct {
	MemtableSize int  // flush the memtable past this many bytes [4 MiB]
	NoSync       bool // do not fsync the WAL on every batch
	// DisableWAL writes batches to the memtable only. Nothing is durable
	// until a flush; a crash loses the memtable. Only for callers that can
	// replay what was lost from their own log (the Raft state machine,
	// ablation A3), and that call Flush before relying on durability.
	DisableWAL bool
	// IgnoreBloom reads data blocks without asking the bloom filters
	// first. Measurement only (EVAL 7, bloom benefit).
	IgnoreBloom bool
	WAL         wal.Options

	L0CompactionTrigger int   // compact L0 at this many files [4]
	L0StopWrites        int   // refuse writes at this many L0 files [12]
	BaseLevelSize       int64 // target size of L1; each deeper level is 10x [10 MiB]
	TableSize           int64 // target size of a compaction output table [2 MiB]

	// ManualMaintenance stops Apply from compacting inline. The caller runs
	// MaintenanceStep (the production shell does it from a goroutine), and
	// Apply returns ErrWriteStall while L0 is at L0StopWrites.
	ManualMaintenance bool
}

func (o Options) withDefaults() Options {
	if o.MemtableSize <= 0 {
		o.MemtableSize = 4 << 20
	}
	if o.L0CompactionTrigger <= 0 {
		o.L0CompactionTrigger = 4
	}
	if o.L0StopWrites <= 0 {
		o.L0StopWrites = max(12, o.L0CompactionTrigger+1)
	}
	if o.BaseLevelSize <= 0 {
		o.BaseLevelSize = 10 << 20
	}
	if o.TableSize <= 0 {
		o.TableSize = 2 << 20
	}
	return o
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

	// levels[0] may overlap and is ordered oldest first. Each deeper level
	// is ordered by smallest key and never overlaps.
	levels      [numLevels][]*tableFile
	compactPtr  [numLevels][]byte // where the next compaction of a level starts
	manifest    vfs.File
	manifestNum uint64
	nextFile    uint64 // next number for a table or manifest
	logNumber   uint64 // WAL segments below this are already in tables
	snapshots   []*Snapshot

	closed bool
	failed error // a write failed part way; the DB refuses further writes

	job     *compactionJob // incremental compaction in progress (MaintainSome)
	flushes int            // memtable flushes since Open
	m       Metrics
}

// tableFile is one table. The current version holds one reference to each
// live table and every open iterator holds one to each table it reads. The
// file is closed and, once a compaction has replaced it, deleted when the
// last reference goes.
type tableFile struct {
	num      uint64
	info     tableInfo
	t        *table
	refs     int
	obsolete bool
}

func (db *DB) path(name string) string { return path.Join(db.dir, name) }

func (db *DB) unref(tf *tableFile) error {
	tf.refs--
	if tf.refs > 0 {
		return nil
	}
	err := tf.t.close()
	if tf.obsolete {
		if rerr := db.fs.Remove(db.path(tableName(tf.num))); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			err = errors.Join(err, rerr)
		}
	}
	return err
}

// Open opens (or creates) the engine in dir. Recovery:
//
//  1. Read CURRENT and replay the manifest: the live tables.
//  2. Replay WAL segments not yet in a table into a memtable.
//  3. Flush that memtable to a table, start a new WAL segment, write a new
//     manifest naming everything, and switch CURRENT to it.
//  4. Delete old WAL segments, the old manifest, and files no manifest
//     names (left by a crash part way through a flush or compaction).
func Open(fsys vfs.FS, dir string, opts Options) (*DB, error) {
	db := &DB{fs: fsys, dir: dir, opts: opts.withDefaults(), mem: newSkiplist(1), nextFile: 1}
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
	slices.Sort(nums) // file numbers grow, so L0 ends up oldest first
	for _, num := range nums {
		m := st.tables[num]
		if m.level < 0 || m.level >= numLevels {
			return fmt.Errorf("%w: table %d at level %d", ErrCorrupt, num, m.level)
		}
		t, err := openTable(db.fs, db.path(tableName(num)))
		if err != nil {
			return fmt.Errorf("lsm: table %d named in the manifest: %w", num, err)
		}
		tf := &tableFile{num: num, t: t, refs: 1,
			info: tableInfo{Size: int64(m.size), Smallest: m.smallest, Largest: m.largest}}
		db.levels[m.level] = append(db.levels[m.level], tf)
	}
	for l := 1; l < numLevels; l++ {
		sortLevel(db.levels[l])
	}
	if err := db.checkLevels(); err != nil {
		return fmt.Errorf("%w: %v", ErrCorrupt, err)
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
		db.levels[0] = append(db.levels[0], tf)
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
	for l, lvl := range db.levels {
		for _, tf := range lvl {
			snap.added = append(snap.added, tf.meta(l))
		}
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

func sortLevel(lvl []*tableFile) {
	slices.SortFunc(lvl, func(a, b *tableFile) int { return bytes.Compare(a.info.Smallest, b.info.Smallest) })
}

// removeObsolete deletes tables and manifests the live state does not name,
// and a leftover CURRENT.tmp. Other files are not ours and are left alone.
func (db *DB) removeObsolete() error {
	names, err := db.fs.List(db.dir)
	if err != nil {
		return err
	}
	live := map[uint64]bool{}
	for _, lvl := range db.levels {
		for _, tf := range lvl {
			live[tf.num] = true
		}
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

func (tf *tableFile) meta(level int) tableMeta {
	return tableMeta{level: level, num: tf.num, size: uint64(tf.info.Size), smallest: tf.info.Smallest, largest: tf.info.Largest}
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
	db.m.FlushBytes += info.Size
	return &tableFile{num: num, info: info, t: t, refs: 1}, nil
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
// Unless maintenance is manual, compactions the flush made due run next.
func (db *DB) Flush() error {
	if err := db.writable(); err != nil {
		return err
	}
	if db.mem.count == 0 {
		return nil
	}
	if err := db.flush(); err != nil {
		return db.fail("flush", err)
	}
	return db.autoMaintain()
}

func (db *DB) writable() error {
	if db.closed {
		return ErrClosed
	}
	return db.failed
}

func (db *DB) fail(what string, err error) error {
	db.failed = fmt.Errorf("lsm: %s failed, DB must be reopened: %w", what, err)
	return db.failed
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
	edit := versionEdit{logNumber: seg, nextFile: db.nextFile, lastSeq: db.seq, added: []tableMeta{tf.meta(0)}}
	if err := appendEdit(db.manifest, edit); err != nil {
		tf.t.close()
		return err
	}
	db.levels[0] = append(db.levels[0], tf)
	db.mem = newSkiplist(1)
	db.logNumber = seg
	db.flushes++
	return db.wal.RemoveBefore(seg)
}

// autoMaintain runs compactions inline until none is due, unless the
// caller asked to run them itself.
func (db *DB) autoMaintain() error {
	if db.opts.ManualMaintenance {
		return nil
	}
	for {
		did, err := db.MaintenanceStep()
		if err != nil || !did {
			return err
		}
	}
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

// Stalled reports whether L0 is so deep that writes must wait for a
// compaction.
func (db *DB) Stalled() bool { return len(db.levels[0]) >= db.opts.L0StopWrites }

// Apply writes a batch atomically: one WAL record, fsynced unless NoSync,
// then the memtable, then a flush if the memtable is full. If it returns an
// error other than ErrWriteStall the batch may or may not be durable, and
// the DB must be reopened.
func (db *DB) Apply(b *Batch) error {
	if err := db.writable(); err != nil {
		return err
	}
	if db.Stalled() {
		if db.opts.ManualMaintenance {
			return ErrWriteStall
		}
		if err := db.autoMaintain(); err != nil {
			return err
		}
	}
	if len(b.ops) == 0 {
		return nil
	}
	seq := db.seq + 1
	if !db.opts.DisableWAL {
		data := encodeBatch(seq, b)
		_, err := db.wal.Append(wal.Record{Type: wal.TypeEntry, Data: data})
		if err == nil && !db.opts.NoSync {
			err = db.wal.Sync()
		}
		if err != nil {
			return db.fail("write", err)
		}
		db.m.WALBytes += int64(wal.HeaderSize + len(data))
	}
	for _, op := range b.ops {
		db.m.UserBytes += int64(len(op.key) + len(op.value))
	}
	db.insert(seq, b.ops)
	if db.mem.bytes >= db.opts.MemtableSize {
		return db.Flush()
	}
	return nil
}

// Get returns the newest value of key, or false if it does not exist.
func (db *DB) Get(key []byte) ([]byte, bool, error) {
	if db.closed {
		return nil, false, ErrClosed
	}
	return db.get(key, db.seq)
}

// get returns the newest version of key at or below readSeq. It looks in
// the memtable, then L0 newest first, then one table per deeper level, and
// stops at the first version it finds (a tombstone means "not found").
func (db *DB) get(key []byte, readSeq uint64) ([]byte, bool, error) {
	db.m.LastReadTables = 0
	it := db.mem.iter()
	it.seekGE(key)
	for it.valid() && bytes.Equal(it.key().ukey, key) && it.key().seq > readSeq {
		it.next()
	}
	if it.valid() && bytes.Equal(it.key().ukey, key) {
		if it.key().kind == KindPut {
			return bytes.Clone(it.value()), true, nil
		}
		return nil, false, nil
	}
	result := func(v []byte, kind Kind) ([]byte, bool, error) {
		if kind == KindPut {
			return v, true, nil
		}
		return nil, false, nil // newest visible version is a tombstone
	}
	for i := len(db.levels[0]) - 1; i >= 0; i-- { // L0 may overlap: newest first
		if v, kind, ok, err := db.probe(db.levels[0][i], key, readSeq); err != nil || ok {
			if err != nil {
				return nil, false, err
			}
			return result(v, kind)
		}
	}
	for l := 1; l < numLevels; l++ { // one candidate per deeper level
		lvl := db.levels[l]
		j := sort.Search(len(lvl), func(i int) bool { return bytes.Compare(lvl[i].info.Largest, key) >= 0 })
		if j == len(lvl) {
			continue
		}
		if v, kind, ok, err := db.probe(lvl[j], key, readSeq); err != nil || ok {
			if err != nil {
				return nil, false, err
			}
			return result(v, kind)
		}
	}
	return nil, false, nil
}

// probe looks for key in one table: key range first (free), then the bloom
// filter (no disk read), then one data block.
func (db *DB) probe(tf *tableFile, key []byte, readSeq uint64) ([]byte, Kind, bool, error) {
	if bytes.Compare(key, tf.info.Smallest) < 0 || bytes.Compare(key, tf.info.Largest) > 0 {
		return nil, 0, false, nil
	}
	db.m.LastReadTables++
	db.m.TablesProbed++
	if !db.opts.IgnoreBloom && !tf.t.filter.mayContain(key) {
		db.m.BloomSkips++
		return nil, 0, false, nil
	}
	db.m.BlockReads++
	return tf.t.lookup(key, readSeq)
}

// Sync makes every applied batch durable (for NoSync mode).
func (db *DB) Sync() error {
	if err := db.writable(); err != nil {
		return err
	}
	if err := db.wal.Sync(); err != nil {
		return db.fail("sync", err)
	}
	return nil
}

// LastSeq returns the last sequence number used.
func (db *DB) LastSeq() uint64 { return db.seq }

// Close closes the WAL, the manifest and the tables. Iterators must not be
// used after Close.
func (db *DB) Close() error {
	if db.closed {
		return ErrClosed
	}
	db.closed = true
	return db.closeFiles()
}

func (db *DB) closeFiles() error {
	var errs []error
	if db.job != nil {
		db.job.abort()
		db.job = nil
	}
	if db.wal != nil {
		errs = append(errs, db.wal.Close())
	}
	if db.manifest != nil {
		errs = append(errs, db.manifest.Close())
	}
	for _, lvl := range db.levels {
		for _, tf := range lvl {
			errs = append(errs, tf.t.close())
		}
	}
	return errors.Join(errs...)
}
