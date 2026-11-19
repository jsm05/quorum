package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/jsm05/quorum/internal/bugs"
)

const (
	numLevels       = 7
	levelMultiplier = 10
)

// ErrWriteStall is returned by Apply when L0 is too deep and maintenance
// is manual: the caller must run MaintenanceStep first.
var ErrWriteStall = errors.New("lsm: write stall: too many L0 tables, run MaintenanceStep")

// ---- Snapshots ----

// Snapshot is a consistent read view pinned at a sequence number. While it
// is held, compaction keeps every version it can see. Snapshots live in
// memory only: a crash releases them.
type Snapshot struct {
	db       *DB
	seq      uint64
	released bool
}

// NewSnapshot pins the current state.
func (db *DB) NewSnapshot() *Snapshot {
	s := &Snapshot{db: db, seq: db.seq}
	db.snapshots = append(db.snapshots, s)
	return s
}

// Seq returns the sequence number the snapshot reads at.
func (s *Snapshot) Seq() uint64 { return s.seq }

// Get reads key as of the snapshot.
func (s *Snapshot) Get(key []byte) ([]byte, bool, error) {
	if s.released || s.db.closed {
		return nil, false, ErrClosed
	}
	return s.db.get(key, s.seq)
}

// NewIterator iterates the state as of the snapshot.
func (s *Snapshot) NewIterator() *Iterator { return s.db.newIterator(s.seq) }

// Release unpins the snapshot. The next compaction may collect the
// versions only it could see.
func (s *Snapshot) Release() {
	if s.released {
		return
	}
	s.released = true
	if i := slices.Index(s.db.snapshots, s); i >= 0 {
		s.db.snapshots = slices.Delete(s.db.snapshots, i, i+1)
	}
}

// snapshotSeqs returns the pinned sequence numbers, ascending, deduplicated.
func (db *DB) snapshotSeqs() []uint64 {
	seqs := make([]uint64, 0, len(db.snapshots))
	for _, s := range db.snapshots {
		seqs = append(seqs, s.seq)
	}
	slices.Sort(seqs)
	return slices.Compact(seqs)
}

// ---- Iterators ----

// NewIterator returns an iterator over the current state, positioned at the
// first live key. It is a consistent view: later writes and compactions do
// not change what it returns. Close it to let compaction delete the tables
// it reads.
func (db *DB) NewIterator() *Iterator { return db.newIterator(db.seq) }

func (db *DB) newIterator(readSeq uint64) *Iterator {
	srcs := []internalIter{db.mem.iter()}
	var held []*tableFile
	for i := len(db.levels[0]) - 1; i >= 0; i-- {
		tf := db.levels[0][i]
		srcs = append(srcs, tf.t.iter())
		held = append(held, tf)
	}
	for l := 1; l < numLevels; l++ {
		if len(db.levels[l]) > 0 {
			// A copy: compaction edits db.levels in place, and this view
			// must not change under the iterator.
			lvl := slices.Clone(db.levels[l])
			srcs = append(srcs, newConcatIter(lvl))
			held = append(held, lvl...)
		}
	}
	for _, tf := range held {
		tf.refs++
	}
	release := func() {
		for _, tf := range held {
			db.unref(tf) // best effort: a file left behind is removed on Open
		}
	}
	return newUserIter(newMergeIter(srcs), readSeq, release)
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
// there are no ties. Sources are few (memtable, L0 tables, one per deeper
// level), so a linear scan for the smallest is as fast as a heap.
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

// concatIter walks the tables of one level (sorted, not overlapping) as
// one stream, opening the next table when one runs out.
type concatIter struct {
	tables []*tableFile
	i      int
	cur    internalIter
	e      error
}

func newConcatIter(tables []*tableFile) *concatIter {
	c := &concatIter{tables: tables}
	c.open(0, nil)
	return c
}

// open positions the iterator at table i (seeking to ukey if not nil),
// moving on to later tables until one has an entry.
func (c *concatIter) open(i int, ukey []byte) {
	for c.i = i; c.i < len(c.tables); c.i++ {
		c.cur = c.tables[c.i].t.iter()
		if ukey != nil {
			c.cur.seekGE(ukey)
		}
		if c.e = c.cur.err(); c.e != nil || c.cur.valid() {
			return
		}
	}
	c.cur = nil
}

func (c *concatIter) valid() bool   { return c.cur != nil && c.e == nil && c.cur.valid() }
func (c *concatIter) key() ikey     { return c.cur.key() }
func (c *concatIter) value() []byte { return c.cur.value() }
func (c *concatIter) err() error    { return c.e }

func (c *concatIter) next() {
	c.cur.next()
	if c.e = c.cur.err(); c.e == nil && !c.cur.valid() {
		c.open(c.i+1, nil)
	}
}

func (c *concatIter) seekGE(ukey []byte) {
	i := sort.Search(len(c.tables), func(i int) bool { return bytes.Compare(c.tables[i].info.Largest, ukey) >= 0 })
	c.open(i, ukey)
}

// Iterator walks live keys in order as of one sequence number: for each
// user key it shows the newest version at or below that number, and hides
// keys whose visible version is a tombstone. Check Err when Valid turns
// false, and Close it when done.
type Iterator struct {
	src     internalIter
	readSeq uint64
	release func()
}

func newUserIter(src internalIter, readSeq uint64, release func()) *Iterator {
	it := &Iterator{src: src, readSeq: readSeq, release: release}
	it.settle()
	return it
}

// settle moves the source to the newest visible version of a live key:
// past versions newer than the read sequence and past deleted keys.
func (it *Iterator) settle() {
	for it.src.valid() {
		k := it.src.key()
		switch {
		case k.seq > it.readSeq:
			it.src.next()
		case k.kind == KindDelete:
			it.skipKey(k.ukey)
		default:
			return
		}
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

// Close releases the tables the iterator holds. Safe to call twice.
func (it *Iterator) Close() {
	if it.release != nil {
		it.release()
		it.release = nil
	}
}

// ---- Compaction ----

// compaction merges inputs[0] (from level) with the overlapping inputs[1]
// (from level+1) into new tables at out, which is level+1, or level itself
// for an in-place rewrite (CompactAll on the deepest level).
type compaction struct {
	level  int
	out    int
	inputs [2][]*tableFile
}

func (db *DB) maxBytes(level int) int64 {
	n := db.opts.BaseLevelSize
	for l := 1; l < level; l++ {
		n *= levelMultiplier
	}
	return n
}

func levelBytes(lvl []*tableFile) int64 {
	var n int64
	for _, tf := range lvl {
		n += tf.info.Size
	}
	return n
}

// overlapping returns the tables of a sorted level that overlap [lo, hi].
func overlapping(lvl []*tableFile, lo, hi []byte) []*tableFile {
	var out []*tableFile
	for _, tf := range lvl {
		if bytes.Compare(tf.info.Largest, lo) >= 0 && bytes.Compare(tf.info.Smallest, hi) <= 0 {
			out = append(out, tf)
		}
	}
	return out
}

// keyRange returns the smallest and largest user key over tables.
func keyRange(tables []*tableFile) (lo, hi []byte) {
	for i, tf := range tables {
		if i == 0 || bytes.Compare(tf.info.Smallest, lo) < 0 {
			lo = tf.info.Smallest
		}
		if i == 0 || bytes.Compare(tf.info.Largest, hi) > 0 {
			hi = tf.info.Largest
		}
	}
	return lo, hi
}

// pickCompaction returns the most urgent compaction, or nil. L0 is scored
// by file count (every L0 table costs every read a probe), deeper levels
// by size against their target.
func (db *DB) pickCompaction() *compaction {
	best, bestScore := -1, 1.0
	if s := float64(len(db.levels[0])) / float64(db.opts.L0CompactionTrigger); s >= bestScore {
		best, bestScore = 0, s
	}
	for l := 1; l < numLevels-1; l++ {
		if s := float64(levelBytes(db.levels[l])) / float64(db.maxBytes(l)); s > bestScore {
			best, bestScore = l, s
		}
	}
	switch {
	case best < 0:
		return nil
	case best == 0:
		return db.levelCompaction(0)
	}
	// One table, round robin through the key space, so every part of the
	// level gets pushed down in turn.
	lvl := db.levels[best]
	i := 0
	if p := db.compactPtr[best]; p != nil {
		i = sort.Search(len(lvl), func(i int) bool { return bytes.Compare(lvl[i].info.Smallest, p) > 0 })
		if i == len(lvl) {
			i = 0
		}
	}
	c := &compaction{level: best, out: best + 1}
	c.inputs[0] = []*tableFile{lvl[i]}
	c.inputs[1] = overlapping(db.levels[best+1], lvl[i].info.Smallest, lvl[i].info.Largest)
	return c
}

// levelCompaction takes every table of level and the overlapping tables of
// the next level. For L0 it must take all of them: a newer L0 table left
// behind would end up above an older one compacted below it, and reads
// would find the older version first.
func (db *DB) levelCompaction(level int) *compaction {
	if level >= numLevels-1 || len(db.levels[level]) == 0 {
		return nil
	}
	c := &compaction{level: level, out: level + 1}
	c.inputs[0] = slices.Clone(db.levels[level])
	lo, hi := keyRange(c.inputs[0])
	c.inputs[1] = overlapping(db.levels[level+1], lo, hi)
	return c
}

// MaintenanceStep runs at most one compaction and reports whether it did.
// In the simulator it is called inline (Apply does it unless
// ManualMaintenance is set); the production shell calls it from a
// goroutine.
func (db *DB) MaintenanceStep() (bool, error) {
	if err := db.writable(); err != nil {
		return false, err
	}
	if db.job != nil {
		return db.MaintainSome(math.MaxInt64)
	}
	c := db.pickCompaction()
	if c == nil {
		return false, nil
	}
	if err := db.runCompaction(c); err != nil {
		return false, db.fail("compaction", err)
	}
	return true, nil
}

// NeedsMaintenance reports whether a compaction is due or in progress.
func (db *DB) NeedsMaintenance() bool { return db.job != nil || db.pickCompaction() != nil }

// compactLevel compacts all of level into the next level (tests and
// CompactAll).
func (db *DB) compactLevel(level int) error {
	if err := db.finishJob(); err != nil {
		return err
	}
	return db.run(db.levelCompaction(level))
}

// finishJob completes an incremental compaction in progress, so a whole
// compaction can start from the current tables (one at a time).
func (db *DB) finishJob() error {
	if db.job == nil {
		return nil
	}
	_, err := db.MaintainSome(math.MaxInt64)
	return err
}

// compactInPlace rewrites all of a level (L1 or deeper) into itself.
func (db *DB) compactInPlace(level int) error {
	if err := db.finishJob(); err != nil {
		return err
	}
	if level < 1 || len(db.levels[level]) == 0 {
		return nil
	}
	return db.run(&compaction{level: level, out: level, inputs: [2][]*tableFile{slices.Clone(db.levels[level]), nil}})
}

func (db *DB) run(c *compaction) error {
	if err := db.writable(); err != nil {
		return err
	}

	if c == nil {
		return nil
	}
	if err := db.runCompaction(c); err != nil {
		return db.fail("compaction", err)
	}
	return nil
}

// CompactAll flushes the memtable, pushes every level down into the
// deepest non-empty one (at least L1), then rewrites that level in place.
// Tombstones and versions no snapshot needs are gone afterwards.
func (db *DB) CompactAll() error {
	if err := db.writable(); err != nil {
		return err
	}
	if db.mem.count > 0 {
		if err := db.flush(); err != nil {
			return db.fail("flush", err)
		}
	}
	deepest := 1
	for l := 1; l < numLevels; l++ {
		if len(db.levels[l]) > 0 {
			deepest = l
		}
	}
	for l := 0; l < deepest; l++ {
		if err := db.compactLevel(l); err != nil {
			return err
		}
	}
	return db.compactInPlace(deepest)
}

// isBaseLevel reports whether no level below out can hold ukey, so a
// tombstone written to out has nothing left to hide.
func (db *DB) isBaseLevel(ukey []byte, out int) bool {
	for l := out + 1; l < numLevels; l++ {
		if len(overlapping(db.levels[l], ukey, ukey)) > 0 {
			return false
		}
	}
	return true
}

// runCompaction merges the inputs and installs the result. Crash safety
// follows the flush: write and fsync the outputs and the directory, fsync a
// manifest edit that swaps inputs for outputs, and only then delete the
// inputs. A crash before the edit leaves unnamed outputs; after it,
// unnamed inputs. Open deletes either.
//
// Which versions survive: the pinned snapshots cut the sequence space into
// stripes. A reader at any snapshot (or now) sees only the newest version
// of a key in each stripe, so older versions in the same stripe go. A
// tombstone in the lowest stripe also goes, but only if no deeper level
// holds the key: otherwise the older value below it would come back.
func (db *DB) runCompaction(c *compaction) error {
	_, err := db.stepJob(db.newJob(c), math.MaxInt64)
	return err
}

// compactionJob is one compaction in progress. It can advance a bounded
// amount at a time (MaintainSome), so a big compaction does not have to
// stop everything else while it runs: the caller interleaves it with
// other work. Only one job exists at a time, so no two compactions touch
// the same tables. Inputs stay in the live version (and readable) until
// the job installs its outputs.
type compactionJob struct {
	c          *compaction
	m          *mergeIter
	stripe     func(seq uint64) int
	outputs    []*tableFile
	w          *tableWriter
	num        uint64
	lastKey    []byte
	lastStripe int
}

func (db *DB) newJob(c *compaction) *compactionJob {
	var srcs []internalIter
	for _, in := range c.inputs {
		for _, tf := range in {
			srcs = append(srcs, tf.t.iter())
		}
	}
	// Snapshots taken after this point read at sequence numbers above
	// every input version, so they cannot split a stripe of the inputs;
	// snapshots released meanwhile only make the job keep a little more.
	snaps := db.snapshotSeqs()
	return &compactionJob{c: c, m: newMergeIter(srcs), lastStripe: -1,
		stripe: func(seq uint64) int { return sort.Search(len(snaps), func(i int) bool { return snaps[i] >= seq }) }}
}

// abort closes the job's open files. Its outputs were never named in the
// manifest, so Open removes them.
func (j *compactionJob) abort() {
	if j.w != nil {
		j.w.f.Close()
		j.w = nil
	}
	for _, tf := range j.outputs {
		if tf.t != nil {
			tf.t.close()
		}
	}
}

// finishTable closes the current output table and makes it durable.
func (db *DB) finishTable(j *compactionJob) error {
	info, err := j.w.finish()
	if err == nil {
		err = j.w.f.Sync()
	}
	if cerr := j.w.f.Close(); err == nil {
		err = cerr
	}
	j.w = nil
	if err != nil {
		return err
	}
	j.outputs = append(j.outputs, &tableFile{num: j.num, info: info, refs: 1})
	db.m.CompactionBytes += info.Size
	return nil
}

// stepJob merges up to budget bytes of the job's input, and installs the
// result when the input runs out. It reports whether the job finished.
// On error the job is aborted.
func (db *DB) stepJob(j *compactionJob, budget int64) (bool, error) {
	fail := func(err error) (bool, error) {
		j.abort()
		return true, err
	}
	out := j.c.out
	var done int64
	for ; j.m.valid(); j.m.next() {
		if done >= budget {
			return false, nil // resume at this entry next time
		}
		k := j.m.key()
		done += int64(len(k.ukey) + len(j.m.value()) + 16)
		newKey := j.lastKey == nil || !bytes.Equal(k.ukey, j.lastKey)
		if newKey {
			j.lastKey, j.lastStripe = bytes.Clone(k.ukey), -1
		}
		s := j.stripe(k.seq)
		if s == j.lastStripe {
			continue // a newer version in the same stripe hides this one from every reader
		}
		j.lastStripe = s
		if k.kind == KindDelete && s == 0 && (bugs.On(bugs.B13) || db.isBaseLevel(k.ukey, out)) { // B13: drop tombstones above the bottom level
			continue
		}
		// Split outputs only between user keys, so a level never has one
		// key in two tables.
		if j.w != nil && newKey && j.w.estimatedSize() >= db.opts.TableSize {
			if err := db.finishTable(j); err != nil {
				return fail(err)
			}
		}
		if j.w == nil {
			j.num = db.nextFile
			db.nextFile++
			nf, err := db.fs.Create(db.path(tableName(j.num)))
			if err != nil {
				return fail(err)
			}
			j.w = newTableWriter(nf, defaultBloomK, defaultBlock)
		}
		if err := j.w.add(k, j.m.value()); err != nil {
			return fail(err)
		}
	}
	if err := j.m.err(); err != nil {
		return fail(err)
	}
	if j.w != nil {
		if err := db.finishTable(j); err != nil {
			return fail(err)
		}
	}
	return true, db.install(j)
}

// install makes a finished job's outputs durable and live. Crash safety
// follows the flush: outputs and the directory fsynced, then a manifest
// edit that swaps inputs for outputs fsynced, and only then the inputs
// deleted. A crash before the edit leaves unnamed outputs; after it,
// unnamed inputs. Open deletes either.
func (db *DB) install(j *compactionJob) error {
	c, out, outputs := j.c, j.c.out, j.outputs
	if len(outputs) > 0 {
		if err := db.fs.SyncDir(db.dir); err != nil {
			j.abort()
			return err
		}
	}
	for _, tf := range outputs {
		t, err := openTable(db.fs, db.path(tableName(tf.num)))
		if err != nil {
			j.abort()
			return err
		}
		tf.t = t
	}
	edit := versionEdit{nextFile: db.nextFile}
	for i, in := range c.inputs {
		for _, tf := range in {
			edit.deleted = append(edit.deleted, tableMeta{level: c.level + i, num: tf.num})
		}
	}
	for _, tf := range outputs {
		edit.added = append(edit.added, tf.meta(out))
	}
	if err := appendEdit(db.manifest, edit); err != nil {
		j.abort()
		return err
	}

	// Install the new version, then let go of the inputs.
	gone := map[*tableFile]bool{}
	for _, in := range c.inputs {
		for _, tf := range in {
			gone[tf] = true
		}
	}
	for _, l := range []int{c.level, c.level + 1} {
		db.levels[l] = slices.DeleteFunc(db.levels[l], func(tf *tableFile) bool { return gone[tf] })
	}
	db.levels[out] = append(db.levels[out], outputs...)
	sortLevel(db.levels[out])
	if c.level > 0 && out > c.level {
		_, db.compactPtr[c.level] = keyRange(c.inputs[0])
	}
	db.m.Compactions++
	if err := db.checkLevels(); err != nil { // cheap, and a broken level corrupts every later read
		return fmt.Errorf("lsm: compaction broke the level invariant: %w", err)
	}
	var errs []error
	for _, in := range c.inputs { // in order, not map order: the simulator replays filesystem operations exactly
		for _, tf := range in {
			tf.obsolete = true
			errs = append(errs, db.unref(tf))
		}
	}
	return errors.Join(errs...)
}

// MaintainSome does up to budget bytes of compaction work: it advances
// the compaction in progress, or starts the most urgent one. It reports
// whether there was anything to do. With ManualMaintenance, calling it a
// little at a time keeps every call short: a compaction rewriting tens of
// megabytes no longer stalls the caller for seconds (optimisation A5).
func (db *DB) MaintainSome(budget int64) (bool, error) {
	if err := db.writable(); err != nil {
		return false, err
	}
	if db.job == nil {
		c := db.pickCompaction()
		if c == nil {
			return false, nil
		}
		db.job = db.newJob(c)
	}
	finished, err := db.stepJob(db.job, budget)
	if finished {
		db.job = nil
	}
	if err != nil {
		return true, db.fail("compaction", err)
	}
	return true, nil
}

// checkLevels verifies that L1 and below are sorted and never overlap.
func (db *DB) checkLevels() error {
	for l := 1; l < numLevels; l++ {
		lvl := db.levels[l]
		for i, tf := range lvl {
			if bytes.Compare(tf.info.Smallest, tf.info.Largest) > 0 {
				return fmt.Errorf("level %d table %d: smallest %q > largest %q", l, tf.num, tf.info.Smallest, tf.info.Largest)
			}
			if i > 0 && bytes.Compare(lvl[i-1].info.Largest, tf.info.Smallest) >= 0 {
				return fmt.Errorf("level %d: table %d [%q, %q] overlaps table %d [%q, %q]", l,
					lvl[i-1].num, lvl[i-1].info.Smallest, lvl[i-1].info.Largest, tf.num, tf.info.Smallest, tf.info.Largest)
			}
		}
	}
	return nil
}

// ---- Metrics ----

// Metrics counts the engine's work since Open.
type Metrics struct {
	UserBytes       int64 // keys and values handed to Apply
	WALBytes        int64 // bytes appended to the WAL
	FlushBytes      int64 // table bytes written by flushes
	CompactionBytes int64 // table bytes written by compactions
	Flushes         int
	Compactions     int
	FilesPerLevel   [numLevels]int
	BytesPerLevel   [numLevels]int64
	TablesProbed    int64 // tables a point read had to look at (key range matched)
	BloomSkips      int64 // of those, answered "absent" by the bloom filter
	BlockReads      int64 // data blocks point reads read
	LastReadTables  int   // tables the most recent point read looked at
}

// Metrics returns the counters and the current shape of the levels.
func (db *DB) Metrics() Metrics {
	m := db.m
	m.Flushes = db.flushes
	for l, lvl := range db.levels {
		m.FilesPerLevel[l] = len(lvl)
		m.BytesPerLevel[l] = levelBytes(lvl)
	}
	return m
}

// WriteAmp is bytes written to the WAL and to tables per user byte.
func (m Metrics) WriteAmp() float64 {
	if m.UserBytes == 0 {
		return 0
	}
	return float64(m.WALBytes+m.FlushBytes+m.CompactionBytes) / float64(m.UserBytes)
}

// SpaceAmp is table bytes on disk per byte of live data (the keys and
// values an iterator returns). It scans the whole DB.
func (db *DB) SpaceAmp() (float64, error) {
	it := db.NewIterator()
	defer it.Close()
	var live int64
	for ; it.Valid(); it.Next() {
		live += int64(len(it.Key()) + len(it.Value()))
	}
	if err := it.Err(); err != nil {
		return 0, err
	}
	var disk int64
	for _, lvl := range db.levels {
		disk += levelBytes(lvl)
	}
	if live == 0 {
		return 0, nil
	}
	return float64(disk) / float64(live), nil
}
