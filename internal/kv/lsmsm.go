package kv

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/jsm05/quorum/internal/bugs"
	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/vfs"
)

// LsmSM is the state machine on the LSM engine (DESIGN 8.4). Applying one
// log entry is one atomic engine batch holding the item change, the session
// update and the new applied index and term, so after a crash the engine is
// at some applied index with exactly the state for it, and Raft replays the
// rest from its log.
//
// Key layout:
//
//	0x00               meta: applied index u64, term u64
//	0x01 <id u64 BE>   session record (JSON)
//	0x02 <key>         item (JSON)
//
// The engine runs without its own fsync per batch (the Raft WAL already has
// every entry). Checkpoint fsyncs it; the node only cuts its log up to a
// checkpointed index. With lsm.Options.DisableWAL (ablation A3) the engine
// writes no WAL at all and Checkpoint flushes the memtable instead.
//
// Directory layout, so Restore can swap in a whole new engine atomically:
//
//	ENGINE           "engine-000002\n": the live engine
//	engine-000002/   the LSM
//
// The session table is also kept in memory (it is small and every command
// touches it), rebuilt from the engine on open.
type LsmSM struct {
	core
	fs     vfs.FS
	dir    string
	opts   lsm.Options
	engine uint64
	db     *lsm.DB
	term   uint64     // term of the entry at the applied index
	batch  *lsm.Batch // writes of the command being applied
	err    error      // the engine failed; the node must stop
	rs     *restoring // a snapshot being received chunk by chunk
	stalls int        // writes that found L0 full and ran compaction to completion
	paced  int64      // engine UserBytes at the last Maintain
}

var metaKey = []byte{0x00}

const (
	prefixSession = 0x01
	prefixItem    = 0x02
	pointerName   = "ENGINE"
)

func sessionKey(id uint64) []byte { return binary.BigEndian.AppendUint64([]byte{prefixSession}, id) }
func itemKey(k string) []byte     { return append([]byte{prefixItem}, k...) }
func engineName(n uint64) string  { return fmt.Sprintf("engine-%06d", n) }

// lsmStore is the itemStore of an LsmSM: reads come from the engine, writes
// go into the current batch.
type lsmStore struct{ s *LsmSM }

func (st lsmStore) get(k string) (Item, bool) {
	b, ok, err := st.s.db.Get(itemKey(k))
	if err != nil {
		st.s.setErr(err)
		return nil, false
	}
	if !ok {
		return nil, false
	}
	var it Item
	if err := json.Unmarshal(b, &it); err != nil {
		st.s.setErr(fmt.Errorf("kv: item %q in the engine: %w", k, err))
		return nil, false
	}
	return it, true
}

func (st lsmStore) put(k string, it Item) {
	b, err := json.Marshal(it)
	if err != nil {
		st.s.setErr(err)
		return
	}
	st.s.batch.Put(itemKey(k), b)
}

func (st lsmStore) del(k string) { st.s.batch.Delete(itemKey(k)) }

func (s *LsmSM) setErr(err error) {
	if s.err == nil {
		s.err = err
	}
}

// OpenLsmSM opens the state machine in dir, creating it if needed.
func OpenLsmSM(fs vfs.FS, dir string, maxSessions int, opts lsm.Options) (*LsmSM, error) {
	opts.NoSync = true
	s := &LsmSM{fs: fs, dir: dir, opts: opts}
	s.core = newCore(lsmStore{s}, maxSessions)
	if err := fs.MkdirAll(dir); err != nil {
		return nil, err
	}
	num, err := s.readPointer()
	if err != nil {
		return nil, err
	}
	if num == 0 {
		// New: name the first engine before writing anything to it.
		num = 1
		if err := removeTree(fs, path.Join(dir, engineName(num))); err != nil {
			return nil, err
		}
		if err := s.writePointer(num); err != nil {
			return nil, err
		}
	}
	db, err := lsm.Open(fs, path.Join(dir, engineName(num)), opts)
	if err != nil {
		return nil, fmt.Errorf("kv: open engine %d: %w", num, err)
	}
	s.db, s.engine = db, num
	if err := s.load(); err != nil {
		db.Close()
		return nil, err
	}
	// Engines a crashed Restore left behind (or the one it replaced).
	if err := s.removeOtherEngines(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// load reads the applied index, term and session table from the engine.
func (s *LsmSM) load() error {
	s.applied, s.term = 0, 0
	s.sessions = map[uint64]*session{}
	it := s.db.NewIterator()
	defer it.Close()
	// Keys sort as meta, sessions, items; items are not cached, so stop there.
	for ; it.Valid() && it.Key()[0] != prefixItem; it.Next() {
		k, v := it.Key(), it.Value()
		switch {
		case bytes.Equal(k, metaKey):
			if len(v) != 16 {
				return fmt.Errorf("kv: bad meta record of %d bytes", len(v))
			}
			s.applied, s.term = binary.BigEndian.Uint64(v[:8]), binary.BigEndian.Uint64(v[8:])
		case len(k) == 9 && k[0] == prefixSession:
			var ss snapSession
			if err := json.Unmarshal(v, &ss); err != nil {
				return fmt.Errorf("kv: session record: %w", err)
			}
			s.sessions[ss.ID] = &session{lastSeq: ss.LastSeq, lastUsed: ss.LastUsed, result: ss.Result}
		default:
			return fmt.Errorf("kv: unexpected engine key %q", k)
		}
	}
	return it.Err()
}

func (s *LsmSM) readPointer() (uint64, error) {
	f, err := s.fs.Open(path.Join(s.dir, pointerName))
	if err != nil {
		names, lerr := s.fs.List(s.dir)
		if lerr != nil {
			return 0, lerr
		}
		for _, n := range names {
			if n == pointerName {
				return 0, err // it is there but cannot be opened
			}
		}
		return 0, nil
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return 0, err
	}
	b := make([]byte, size)
	if _, err := f.ReadAt(b, 0); err != nil && err != io.EOF {
		return 0, err
	}
	name, ok := strings.CutSuffix(string(b), "\n")
	numStr, ok2 := strings.CutPrefix(name, "engine-")
	n, perr := strconv.ParseUint(numStr, 10, 64)
	if !ok || !ok2 || perr != nil || n == 0 {
		return 0, fmt.Errorf("kv: %s holds %q", pointerName, b)
	}
	return n, nil
}

// writePointer points ENGINE at engine n: temp file, fsync, rename, fsync
// the directory. Until the directory fsync the switch is not durable.
func (s *LsmSM) writePointer(n uint64) error {
	tmp := path.Join(s.dir, pointerName+".tmp")
	f, err := s.fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write([]byte(engineName(n) + "\n")); err != nil {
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
	if err := s.fs.Rename(tmp, path.Join(s.dir, pointerName)); err != nil {
		return err
	}
	return s.fs.SyncDir(s.dir)
}

func (s *LsmSM) removeOtherEngines() error {
	names, err := s.fs.List(s.dir)
	if err != nil {
		return err
	}
	for _, n := range names {
		if strings.HasPrefix(n, "engine-") && n != engineName(s.engine) {
			if err := removeTree(s.fs, path.Join(s.dir, n)); err != nil {
				return err
			}
		}
	}
	return nil
}

// removeTree deletes every file under dir. vfs has no way to remove a
// directory itself; empty directories are harmless and reused.
func removeTree(fs vfs.FS, dir string) error {
	names, err := fs.List(dir)
	if err != nil {
		return nil // not there (or not a directory): nothing to do
	}
	for _, n := range names {
		p := path.Join(dir, n)
		if _, lerr := fs.List(p); lerr == nil {
			if err := removeTree(fs, p); err != nil {
				return err
			}
			continue
		}
		if err := fs.Remove(p); err != nil {
			return err
		}
	}
	return nil
}

// Apply applies the entry at index (from term) in one engine batch.
func (s *LsmSM) Apply(index, term uint64, data []byte) Result {
	if s.err != nil {
		return Result{Status: StatusInvalid, Err: s.err.Error()}
	}
	s.batch = &lsm.Batch{}
	r := s.apply(index, data)
	for _, id := range s.touched {
		if sess, ok := s.sessions[id]; ok {
			s.batch.Put(sessionKey(id), encodeSession(id, sess))
		} else {
			s.batch.Delete(sessionKey(id))
		}
	}
	s.touched = s.touched[:0]
	s.term = term
	s.batch.Put(metaKey, binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, index), term))
	if s.err == nil {
		if s.db.Stalled() {
			s.stalls++
		}
		s.setErr(applyBatch(s.db, s.batch))
	}
	s.batch = nil
	return r
}

// WriteStalls counts writes that found L0 full under step compaction and
// had to run compaction to completion inside Apply (a long loop turn).
func (s *LsmSM) WriteStalls() int { return s.stalls }

// applyBatch writes b. When L0 is full and compaction runs a step at a time
// (A5, ManualMaintenance), Apply refuses with ErrWriteStall; finish the
// compaction now and retry. Rare in Apply, where the steps between loop
// turns normally keep up; certain in Restore, which writes a whole snapshot
// at once.
func applyBatch(db *lsm.DB, b *lsm.Batch) error {
	for {
		err := db.Apply(b)
		if !errors.Is(err, lsm.ErrWriteStall) {
			return err
		}
		if _, err := db.MaintainSome(math.MaxInt64); err != nil {
			return err
		}
	}
}

func encodeSession(id uint64, s *session) []byte {
	b, err := json.Marshal(snapSession{ID: id, LastSeq: s.lastSeq, LastUsed: s.lastUsed, Result: s.result})
	if err != nil {
		panic(fmt.Sprintf("kv: session %d: %v", id, err))
	}
	return b
}

// MaintenanceBudget is the size of one compaction step, and the least work
// one Maintain call does.
const MaintenanceBudget = 64 << 10

// CompactionDebt is how many bytes of compaction work Maintain does per byte
// written since the last call: above the engine's write amplification
// (about 5 under W1, 9 to 11 under W3), so compaction keeps pace.
const CompactionDebt = 12

// Maintain advances compaction when the engine runs with ManualMaintenance
// (A5); otherwise compaction happens inside Apply and this does nothing.
// It does work in proportion to what was written since the last call: a
// fixed step per call fell behind once a loop turn could apply 256 entries
// (M16), L0 filled up, and writes ran whole compactions inside Apply.
func (s *LsmSM) Maintain() {
	if !s.opts.ManualMaintenance || s.err != nil {
		return
	}
	written := s.db.Metrics().UserBytes - s.paced
	if written < 0 { // a new engine after a restore
		written = 0
	}
	s.paced += written
	budget := max(int64(MaintenanceBudget), written*CompactionDebt)
	for done := int64(0); done < budget; done += MaintenanceBudget {
		more, err := s.db.MaintainSome(MaintenanceBudget)
		if err != nil {
			s.setErr(err)
			return
		}
		if !more {
			return
		}
	}
}

// AppliedTerm returns the term of the entry at the applied index.
func (s *LsmSM) AppliedTerm() uint64 { return s.term }

// Err returns the engine error that stopped the state machine, if any.
func (s *LsmSM) Err() error { return s.err }

// Checkpoint makes every applied entry durable: an fsync of the engine's
// WAL, or, with the WAL disabled (ablation A3), a memtable flush.
func (s *LsmSM) Checkpoint() error {
	if s.err != nil {
		return s.err
	}
	s.setErr(durable(s.db, s.opts))
	return s.err
}

func durable(db *lsm.DB, opts lsm.Options) error {
	if opts.DisableWAL {
		return db.Flush()
	}
	return db.Sync()
}

// Hash returns the same hash a MemSM in this state would.
func (s *LsmSM) Hash() uint64 {
	return hashState(func(fn func(string, Item)) {
		it := s.db.NewIterator()
		defer it.Close()
		for it.SeekGE([]byte{prefixItem}); it.Valid(); it.Next() {
			var item Item
			if err := json.Unmarshal(it.Value(), &item); err != nil {
				s.setErr(err)
				return
			}
			fn(string(it.Key()[1:]), item)
		}
		s.setErr(it.Err())
	}, s.sessions)
}

// SnapshotSource is a snapshot pinned at one applied index. The engine
// keeps changing underneath it; Bytes still returns the pinned state.
type SnapshotSource struct {
	it          *lsm.Iterator
	maxSessions int
}

// OpenSnapshot pins the current state. Close it when done.
func (s *LsmSM) OpenSnapshot() *SnapshotSource {
	return &SnapshotSource{it: s.db.NewIterator(), maxSessions: s.maxSessions}
}

// Bytes reads the pinned state and encodes it in the snapshot format MemSM
// uses, so either state machine can restore it.
func (src *SnapshotSource) Bytes() ([]byte, error) {
	var applied uint64
	items := map[string]Item{}
	sessions := map[uint64]*session{}
	it := src.it
	for it.SeekGE(nil); it.Valid(); it.Next() {
		k, v := it.Key(), it.Value()
		switch {
		case bytes.Equal(k, metaKey):
			applied = binary.BigEndian.Uint64(v[:8])
		case k[0] == prefixSession:
			var ss snapSession
			if err := json.Unmarshal(v, &ss); err != nil {
				return nil, err
			}
			sessions[ss.ID] = &session{lastSeq: ss.LastSeq, lastUsed: ss.LastUsed, result: ss.Result}
		case k[0] == prefixItem:
			var item Item
			if err := json.Unmarshal(v, &item); err != nil {
				return nil, err
			}
			items[string(k[1:])] = item
		}
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return encodeSnapshot(applied, src.maxSessions, items, sessions), nil
}

// Close releases the pinned tables.
func (src *SnapshotSource) Close() { src.it.Close() }

// Snapshot encodes the current state.
func (s *LsmSM) Snapshot() ([]byte, error) {
	src := s.OpenSnapshot()
	defer src.Close()
	return src.Bytes()
}

// Restore replaces the whole state with a snapshot: build a new engine in
// a fresh directory, fsync it, switch ENGINE to it, then delete the old
// one. A crash before the switch is durable leaves the old engine; after,
// the new one.
func (s *LsmSM) Restore(term uint64, data []byte) error {
	if s.err != nil {
		return s.err
	}
	f, sessions, err := decodeSnapshot(data)
	if err != nil {
		return err
	}
	num := s.engine + 1
	dir := path.Join(s.dir, engineName(num))
	if err := removeTree(s.fs, dir); err != nil {
		return err
	}
	db, err := lsm.Open(s.fs, dir, s.opts)
	if err != nil {
		return err
	}
	fail := func(err error) error {
		db.Close()
		return err
	}
	b := &lsm.Batch{}
	flush := func(force bool) error {
		if b.Len() >= 256 || (force && b.Len() > 0) {
			if err := applyBatch(db, b); err != nil {
				return err
			}
			b = &lsm.Batch{}
		}
		return nil
	}
	// Sorted, not map order: batch boundaries decide when the engine flushes,
	// and the simulator needs every run of a seed to do the same disk work.
	keys := make([]string, 0, len(f.Items))
	for k := range f.Items {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		v, err := json.Marshal(f.Items[k])
		if err != nil {
			return fail(err)
		}
		b.Put(itemKey(k), v)
		if err := flush(false); err != nil {
			return fail(err)
		}
	}
	ids := make([]uint64, 0, len(sessions))
	for id := range sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		b.Put(sessionKey(id), encodeSession(id, sessions[id]))
		if err := flush(false); err != nil {
			return fail(err)
		}
	}
	b.Put(metaKey, binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, f.Applied), term))
	if err := flush(true); err != nil {
		return fail(err)
	}
	if err := durable(db, s.opts); err != nil {
		return fail(err)
	}
	if err := s.writePointer(num); err != nil {
		return fail(err)
	}
	// The switch is durable: the new engine is the state machine now.
	old := s.db
	s.db, s.engine = db, num
	s.paced = db.Metrics().UserBytes // a restore is not debt for Maintain
	s.applied, s.term, s.maxSessions, s.sessions = f.Applied, term, f.MaxSessions, sessions
	if err := old.Close(); err != nil && !errors.Is(err, lsm.ErrClosed) {
		return err
	}
	return s.removeOtherEngines()
}

// ---- Streamed snapshots (M15) ----
//
// A stream reads a pinned engine iterator a chunk at a time and sends the
// raw engine records (sessions, then items), so neither side ever holds
// the whole state: the leader reads about one chunk per call, and the
// follower writes each chunk straight into a new engine directory, which
// Restore's pointer switch makes current at the end.
//
// Chunk format: the first chunk starts with streamMagic; then records of
// | key length uvarint | key | value length uvarint | value |. A chunk that
// starts with '{' instead is the whole-state JSON format (MemSM.Snapshot,
// LsmSM.Snapshot), which is still accepted.

const streamMagic = 'R'

// Stream is a snapshot pinned at one applied index, read in chunks.
type Stream struct {
	sm          *LsmSM
	it          *lsm.Iterator
	index, term uint64
	started     bool
}

// OpenStream pins the current state. Close it when done.
func (s *LsmSM) OpenStream() *Stream {
	return &Stream{sm: s, it: s.db.NewIterator(), index: s.applied, term: s.term}
}

// Point returns the applied index and term the stream was pinned at.
func (st *Stream) Point() (index, term uint64) { return st.index, st.term }

// Next returns the next chunk of about max bytes (a record is never split)
// and whether it is the last. On a read error it returns nil and false and
// records the error on the state machine (Err), so the node stops; nothing
// half-read is sent.
func (st *Stream) Next(max int) ([]byte, bool) {
	var b []byte
	it := st.it
	if !st.started {
		st.started = true
		b = append(b, streamMagic)
		it.SeekGE([]byte{prefixSession}) // past the meta record
	}
	for it.Valid() && len(b) < max {
		k, v := it.Key(), it.Value()
		if k[0] == prefixSession && bugs.On(bugs.B11) { // B11: leave the sessions out
			it.Next()
			continue
		}
		b = binary.AppendUvarint(b, uint64(len(k)))
		b = append(b, k...)
		b = binary.AppendUvarint(b, uint64(len(v)))
		b = append(b, v...)
		it.Next()
	}
	if err := it.Err(); err != nil {
		st.sm.setErr(fmt.Errorf("kv: snapshot stream: %w", err))
		return nil, false
	}
	return b, !it.Valid()
}

// Close releases the pinned tables.
func (st *Stream) Close() { st.it.Close() }

// restoring is a snapshot being received.
type restoring struct {
	index, term uint64
	started     bool
	raw         bool
	json        []byte     // whole-state JSON, if that is what arrives
	db          *lsm.DB    // raw: the new engine being filled
	num         uint64     // raw: its number
	b           *lsm.Batch // raw: records not yet written
}

// BeginRestore starts receiving a snapshot of the state at index (in term),
// dropping any partial one.
func (s *LsmSM) BeginRestore(index, term uint64) error {
	if s.err != nil {
		return s.err
	}
	s.abortRestore()
	s.rs = &restoring{index: index, term: term}
	return nil
}

// RestoreChunk takes the next chunk of the snapshot being received. On an
// error the partial snapshot is dropped.
func (s *LsmSM) RestoreChunk(data []byte) error {
	err := s.restoreChunk(data)
	if err != nil {
		s.abortRestore()
	}
	return err
}

func (s *LsmSM) restoreChunk(data []byte) error {
	rs := s.rs
	if rs == nil {
		return errors.New("kv: snapshot chunk without BeginRestore")
	}
	if !rs.started {
		rs.started = true
		if len(data) > 0 && data[0] == streamMagic {
			rs.raw, data = true, data[1:]
			rs.num = s.engine + 1
			dir := path.Join(s.dir, engineName(rs.num))
			if err := removeTree(s.fs, dir); err != nil {
				return err
			}
			db, err := lsm.Open(s.fs, dir, s.opts)
			if err != nil {
				return err
			}
			rs.db, rs.b = db, &lsm.Batch{}
		}
	}
	if !rs.raw {
		rs.json = append(rs.json, data...)
		return nil
	}
	for len(data) > 0 {
		k, rest, ok := cutField(data)
		if !ok {
			return errors.New("kv: bad snapshot record")
		}
		v, rest, ok := cutField(rest)
		if !ok {
			return errors.New("kv: bad snapshot record")
		}
		rs.b.Put(k, v)
		data = rest
		if rs.b.Len() >= 256 {
			if err := applyBatch(rs.db, rs.b); err != nil {
				return err
			}
			rs.b = &lsm.Batch{}
		}
	}
	return nil
}

// cutField splits a length-prefixed field off the front of b.
func cutField(b []byte) (field, rest []byte, ok bool) {
	n, w := binary.Uvarint(b)
	if w <= 0 || uint64(len(b)-w) < n {
		return nil, nil, false
	}
	return b[w : w+int(n)], b[w+int(n):], true
}

// FinishRestore makes the received snapshot the state, durably: the same
// switch as Restore (fsync the new engine, then the ENGINE pointer).
func (s *LsmSM) FinishRestore() error {
	rs := s.rs
	s.rs = nil
	if rs == nil {
		return errors.New("kv: FinishRestore without BeginRestore")
	}
	if !rs.raw {
		return s.Restore(rs.term, rs.json)
	}
	rs.b.Put(metaKey, binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, rs.index), rs.term))
	fail := func(err error) error {
		rs.db.Close()
		return err
	}
	if err := applyBatch(rs.db, rs.b); err != nil {
		return fail(err)
	}
	if err := durable(rs.db, s.opts); err != nil {
		return fail(err)
	}
	if err := s.writePointer(rs.num); err != nil {
		return fail(err)
	}
	// The switch is durable: the new engine is the state machine now.
	old := s.db
	s.db, s.engine = rs.db, rs.num
	s.paced = rs.db.Metrics().UserBytes // a restore is not debt for Maintain
	if err := s.load(); err != nil {
		return err
	}
	if s.applied != rs.index {
		return fmt.Errorf("kv: restored engine is at %d, want %d", s.applied, rs.index)
	}
	if err := old.Close(); err != nil && !errors.Is(err, lsm.ErrClosed) {
		return err
	}
	return s.removeOtherEngines()
}

// abortRestore drops a partly received snapshot. Its directory is removed
// by the next restore or the next open.
func (s *LsmSM) abortRestore() {
	if s.rs != nil && s.rs.db != nil {
		s.rs.db.Close()
	}
	s.rs = nil
}

// Close closes the engine. Without an engine WAL it flushes first, so a
// clean shutdown keeps everything applied (a crash relies on Raft's log).
func (s *LsmSM) Close() error {
	s.abortRestore()
	var err error
	if s.opts.DisableWAL && s.err == nil {
		err = s.db.Flush()
	}
	return errors.Join(err, s.db.Close())
}

// EngineMetrics returns the LSM engine's counters since it was opened.
func (s *LsmSM) EngineMetrics() lsm.Metrics { return s.db.Metrics() }

// SpaceAmp returns the engine's table bytes per byte of live data (it
// scans the whole engine).
func (s *LsmSM) SpaceAmp() (float64, error) { return s.db.SpaceAmp() }
