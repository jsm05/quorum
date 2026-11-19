package lsm

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"path"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jsm05/quorum/internal/vfs"
)

// smallOpts makes flushes and compactions happen after a few KiB, and
// pushes data below L1 even with a few dozen keys (so tombstones have
// deeper copies to hide, which is what B13 needs).
func smallOpts() Options {
	return Options{MemtableSize: 2048, L0CompactionTrigger: 2, BaseLevelSize: 512, TableSize: 1024}
}

// applyManual applies b, running maintenance while the engine stalls.
func applyManual(t testing.TB, db *DB, b *Batch) {
	t.Helper()
	for {
		err := db.Apply(b)
		if !errors.Is(err, ErrWriteStall) {
			must(t, err)
			return
		}
		_, err = db.MaintenanceStep()
		must(t, err)
	}
}

// iterState reads every live key through it, checking order, and closes it.
func iterState(t testing.TB, it *Iterator) map[string]string {
	t.Helper()
	defer it.Close()
	out := map[string]string{}
	var prev []byte
	for ; it.Valid(); it.Next() {
		if prev != nil && string(it.Key()) <= string(prev) {
			t.Fatalf("iterator out of order: %q after %q", it.Key(), prev)
		}
		prev = slices.Clone(it.Key())
		out[string(it.Key())] = string(it.Value())
	}
	must(t, it.Err())
	return out
}

// checkSnapshot compares a snapshot with the model state at pin time.
func checkSnapshot(t testing.TB, s *Snapshot, model map[string]string, keys int, what string) {
	t.Helper()
	if got := iterState(t, s.NewIterator()); !reflect.DeepEqual(got, model) {
		t.Fatalf("%s: snapshot iterator differs from the pinned state (%d vs %d keys)", what, len(got), len(model))
	}
	for i := 0; i < keys; i++ {
		v, ok, err := s.Get(key(i))
		must(t, err)
		want, wantOK := model[string(key(i))]
		if ok != wantOK || string(v) != want {
			t.Fatalf("%s: snapshot Get(%s) = %q %v, want %q %v", what, key(i), v, ok, want, wantOK)
		}
	}
}

// versionsOf counts the versions of ukey stored in tables.
func versionsOf(t testing.TB, db *DB, ukey string) int {
	t.Helper()
	n := 0
	for _, lvl := range db.levels {
		for _, tf := range lvl {
			for _, v := range versions(t, tf.t.iter()) {
				if string(v.key.ukey) == ukey {
					n++
				}
			}
		}
	}
	return n
}

func diskUsage(t testing.TB, fs vfs.FS, dirs ...string) int64 {
	t.Helper()
	var total int64
	for _, d := range dirs {
		names, err := fs.List(d)
		must(t, err)
		for _, n := range names {
			f, err := fs.Open(path.Join(d, n))
			if err != nil {
				continue // a subdirectory
			}
			size, err := f.Size()
			must(t, err)
			f.Close()
			total += size
		}
	}
	return total
}

// T9.1: the merging iterator over random overlapping sources (memtables
// and tables) with tombstones and versions equals a sorted model, and the
// user iterator at a random read sequence shows the right versions.
func TestMergeIterMatchesModel(t *testing.T) {
	for seed := uint64(1); seed <= 300; seed++ {
		rng := rand.New(rand.NewPCG(seed, 9))
		fs := newFS(seed)
		nsrc := 1 + rng.IntN(6)
		parts := make([][]version, nsrc)
		var all []version
		seq := uint64(0)
		for i := 0; i < 1+rng.IntN(300); i++ {
			seq += 1 + uint64(rng.IntN(3))
			k := ikey{ukey: key(rng.IntN(40)), seq: seq, kind: KindPut}
			v := fmt.Sprintf("v%d", seq)
			if rng.IntN(4) == 0 {
				k.kind, v = KindDelete, ""
			}
			e := version{k, v}
			all = append(all, e)
			p := rng.IntN(nsrc)
			parts[p] = append(parts[p], e)
		}
		less := func(a, b version) int { return compareIkey(a.key, b.key) }
		slices.SortFunc(all, less)
		srcs := make([]internalIter, nsrc)
		for i, part := range parts {
			slices.SortFunc(part, less)
			if i%2 == 0 {
				sl := newSkiplist(seed)
				for _, e := range part {
					sl.insert(e.key, []byte(e.value))
				}
				srcs[i] = sl.iter()
				continue
			}
			name := fmt.Sprintf("t%d.sst", i)
			f, err := fs.Create(name)
			must(t, err)
			w := newTableWriter(f, 10, 256)
			for _, e := range part {
				must(t, w.add(e.key, []byte(e.value)))
			}
			_, err = w.finish()
			must(t, err)
			tb, err := openTable(fs, name)
			must(t, err)
			srcs[i] = tb.iter()
		}
		if got := versions(t, newMergeIter(srcs)); !reflect.DeepEqual(got, all) && !(len(got) == 0 && len(all) == 0) {
			t.Fatalf("seed %d: merged %d versions, model has %d", seed, len(got), len(all))
		}

		// Seek to a random key.
		target := key(rng.IntN(45))
		m := newMergeIter(srcs)
		m.seekGE(target)
		i := slices.IndexFunc(all, func(e version) bool { return string(e.key.ukey) >= string(target) })
		if (i < 0) != !m.valid() || i >= 0 && compareIkey(m.key(), all[i].key) != 0 {
			t.Fatalf("seed %d: seekGE(%s) landed wrong", seed, target)
		}

		// The user view at a random read sequence.
		readSeq := uint64(rng.IntN(int(seq) + 2))
		want := map[string]string{}
		seen := map[string]bool{}
		for _, e := range all { // newest first within each key
			if e.key.seq > readSeq || seen[string(e.key.ukey)] {
				continue
			}
			seen[string(e.key.ukey)] = true
			if e.key.kind == KindPut {
				want[string(e.key.ukey)] = e.value
			}
		}
		m = newMergeIter(srcs)
		m.seekGE(nil)
		if got := iterState(t, newUserIter(m, readSeq, nil)); !reflect.DeepEqual(got, want) {
			t.Fatalf("seed %d: user view at seq %d differs (%d vs %d keys)", seed, readSeq, len(got), len(want))
		}
	}
}

// T9.2: compaction never changes what is visible, on 1,000 random states,
// for the current state and for pinned snapshots.
func TestCompactionKeepsVisibleState(t *testing.T) {
	n := 1000
	if testing.Short() {
		n = 100
	}
	for seed := uint64(1); seed <= uint64(n); seed++ {
		rng := rand.New(rand.NewPCG(seed, 4))
		opts := smallOpts()
		opts.ManualMaintenance = true
		db, err := Open(newFS(seed), dbDir, opts)
		must(t, err)
		model := map[string]string{}
		type pinned struct {
			s     *Snapshot
			model map[string]string
		}
		var snaps []pinned
		for i := 0; i < 20+rng.IntN(200); i++ {
			var b *Batch
			b, model = randomBatch(rng, model, 60, 1+rng.IntN(5))
			applyManual(t, db, b)
			if rng.IntN(15) == 0 {
				snaps = append(snaps, pinned{db.NewSnapshot(), maps(model)})
			}
			if rng.IntN(10) == 0 {
				must(t, db.Flush())
			}
			if rng.IntN(25) == 0 {
				_, err := db.MaintenanceStep()
				must(t, err)
				must(t, db.checkLevels())
			}
		}
		for {
			did, err := db.MaintenanceStep()
			must(t, err)
			must(t, db.checkLevels())
			if !did {
				break
			}
		}
		must(t, db.CompactAll())
		must(t, db.checkLevels())
		if got := state(t, db); !reflect.DeepEqual(got, model) {
			t.Fatalf("seed %d: state changed by compaction", seed)
		}
		checkGets(t, db, model, 60)
		for i, p := range snaps {
			checkSnapshot(t, p.s, p.model, 60, fmt.Sprintf("seed %d snapshot %d", seed, i))
		}
	}
}

// T9.3: after every compaction L1 and below have no overlapping tables.
func TestLevelInvariant(t *testing.T) {
	db, err := Open(newFS(1), dbDir, smallOpts())
	must(t, err)
	rng := rand.New(rand.NewPCG(5, 5))
	model := map[string]string{}
	for i := 0; i < 3000; i++ {
		var b *Batch
		b, model = randomBatch(rng, model, 3000, 1+rng.IntN(8))
		must(t, db.Apply(b))
		must(t, db.checkLevels())
	}
	m := db.Metrics()
	if m.Compactions < 20 {
		t.Fatalf("only %d compactions", m.Compactions)
	}
	deep := 0
	for l := 2; l < numLevels; l++ {
		deep += m.FilesPerLevel[l]
	}
	if deep == 0 {
		t.Fatalf("nothing reached L2 or below: files per level %v", m.FilesPerLevel)
	}
	if got := state(t, db); !reflect.DeepEqual(got, model) {
		t.Fatal("state differs from the model")
	}
}

// T9.4: a tombstone above a deeper copy of its key must survive a
// compaction of the top levels, or the old value comes back.
func TestNoResurrection(t *testing.T) {
	opts := smallOpts()
	opts.ManualMaintenance = true
	db, err := Open(newFS(1), dbDir, opts)
	must(t, err)
	put := func(k, v string) {
		b := &Batch{}
		b.Put([]byte(k), []byte(v))
		must(t, db.Apply(b))
	}
	put("k", "old")
	put("z", "filler")
	must(t, db.Flush())
	must(t, db.compactLevel(0)) // L0 -> L1
	must(t, db.compactLevel(1)) // L1 -> L2
	if versionsOf(t, db, "k") != 1 || len(db.levels[2]) == 0 {
		t.Fatalf("setup: k not pushed to L2 (levels %v)", db.Metrics().FilesPerLevel)
	}
	b := &Batch{}
	b.Delete([]byte("k"))
	must(t, db.Apply(b))
	put("a", "filler")
	must(t, db.Flush())
	must(t, db.compactLevel(0)) // tombstone L0 -> L1, the old value is still in L2
	if v, ok, err := db.Get([]byte("k")); err != nil || ok {
		t.Fatalf("deleted key came back: %q %v %v", v, ok, err)
	}
	if _, ok := state(t, db)["k"]; ok {
		t.Fatal("deleted key came back in the iterator")
	}
	must(t, db.CompactAll()) // now tombstone and value meet and both go
	if v, ok, _ := db.Get([]byte("k")); ok {
		t.Fatalf("deleted key came back after a full compaction: %q", v)
	}
	if n := versionsOf(t, db, "k"); n != 0 {
		t.Fatalf("%d versions of k left after a full compaction", n)
	}
}

// T9.5: a snapshot returns exactly the pin-time state while 10,000 later
// writes and several compactions happen.
func TestSnapshotIsolation(t *testing.T) {
	db, err := Open(newFS(1), dbDir, smallOpts())
	must(t, err)
	rng := rand.New(rand.NewPCG(6, 6))
	model := fill(t, db, rng, map[string]string{}, 300, 100)
	snap := db.NewSnapshot()
	pinned := maps(model)
	it := snap.NewIterator() // opened now, read after everything changed
	for writes := 0; writes < 10000; {
		var b *Batch
		n := 1 + rng.IntN(5)
		b, model = randomBatch(rng, model, 100, n)
		must(t, db.Apply(b))
		writes += n
	}
	if c := db.Metrics().Compactions; c < 5 {
		t.Fatalf("only %d compactions during the writes", c)
	}
	if got := iterState(t, it); !reflect.DeepEqual(got, pinned) {
		t.Fatal("iterator opened before the writes changed")
	}
	checkSnapshot(t, snap, pinned, 100, "after 10,000 writes")
	if got := state(t, db); !reflect.DeepEqual(got, model) {
		t.Fatal("current state differs from the model")
	}
	snap.Release()
}

// T9.6: while a snapshot is pinned, compaction keeps the version it sees;
// after Release the next compaction collects it.
func TestReleaseSnapshot(t *testing.T) {
	opts := smallOpts()
	opts.ManualMaintenance = true
	db, err := Open(newFS(1), dbDir, opts)
	must(t, err)
	put := func(v string) {
		b := &Batch{}
		b.Put([]byte("k"), []byte(v))
		must(t, db.Apply(b))
		must(t, db.Flush())
	}
	put("v0")
	snap := db.NewSnapshot()
	for i := 1; i <= 5; i++ {
		put(fmt.Sprintf("v%d", i))
	}
	must(t, db.CompactAll())
	if n := versionsOf(t, db, "k"); n != 2 {
		t.Fatalf("%d versions of k with a snapshot pinned, want 2 (the snapshot's and the newest)", n)
	}
	if v, _, _ := snap.Get([]byte("k")); string(v) != "v0" {
		t.Fatalf("snapshot sees %q, want v0", v)
	}
	snap.Release()
	must(t, db.CompactAll())
	if n := versionsOf(t, db, "k"); n != 1 {
		t.Fatalf("%d versions of k after Release, want 1", n)
	}
	if v, _, _ := db.Get([]byte("k")); string(v) != "v5" {
		t.Fatalf("Get(k) = %q, want v5", v)
	}
}

// setupCompactable builds the same DB every time: tables in L0, L1 and L2,
// manual maintenance, and returns it with its model.
func setupCompactable(t *testing.T) (*vfs.CrashFS, *DB, map[string]string) {
	fs := newFS(1)
	opts := smallOpts()
	opts.ManualMaintenance = true
	db, err := Open(fs, dbDir, opts)
	must(t, err)
	rng := rand.New(rand.NewPCG(8, 8))
	model := fill(t, db, rng, map[string]string{}, 60, 30)
	must(t, db.Flush())
	must(t, db.compactLevel(0))
	must(t, db.compactLevel(1))
	model = fill(t, db, rng, model, 60, 30)
	must(t, db.Flush())
	must(t, db.compactLevel(0))
	model = fill(t, db, rng, model, 30, 30)
	must(t, db.Flush())
	model = fill(t, db, rng, model, 30, 30)
	must(t, db.Flush())
	return fs, db, model
}

// liveFilesOnly checks that the directory holds exactly the tables the DB
// names, one manifest, CURRENT and the WAL directory.
func liveFilesOnly(t *testing.T, fs vfs.FS, db *DB, what string) {
	t.Helper()
	live := map[string]bool{"CURRENT": true, "wal": true, manifestName(db.manifestNum): true}
	for _, lvl := range db.levels {
		for _, tf := range lvl {
			live[tableName(tf.num)] = true
		}
	}
	names, err := fs.List(dbDir)
	must(t, err)
	for _, n := range names {
		if !live[n] {
			t.Fatalf("%s: leaked file %s (dir %v)", what, n, names)
		}
	}
}

// T9.7: crash at every filesystem operation of one compaction (L0 into L1).
func TestCrashDuringCompaction(t *testing.T) {
	fs, db, _ := setupCompactable(t)
	start := fs.Ops()
	must(t, db.compactLevel(0))
	ops := fs.Ops() - start
	if ops < 8 {
		t.Fatalf("a compaction took only %d filesystem operations", ops)
	}
	for k := 0; k <= ops; k++ {
		for _, tear := range []bool{false, true} {
			what := fmt.Sprintf("crash after %d of %d compaction ops (tear %v)", k, ops, tear)
			fs, db, model := setupCompactable(t)
			fs.CrashAfter(k)
			_ = db.compactLevel(0)
			fs.Crash()
			fs.Restart(vfs.RestartOptions{Tear: tear})
			db, err := Open(fs, dbDir, smallOpts())
			if err != nil {
				t.Fatalf("%s: open: %v", what, err)
			}
			if got := state(t, db); !reflect.DeepEqual(got, model) {
				t.Fatalf("%s: state differs from the model", what)
			}
			checkGets(t, db, model, 30)
			must(t, db.checkLevels())
			liveFilesOnly(t, fs, db, what)
		}
	}
}

// crashSequenceSnap is the full model test: overwrites, deletes, pinned
// snapshots checked against the history, compactions inline, crashes at
// random filesystem operations.
func crashSequenceSnap(t *testing.T, seed uint64) (compactions, deepTables int) {
	rng := rand.New(rand.NewPCG(seed, 11))
	fs := newFS(seed)
	history := []map[string]string{{}}
	durable := 0
	for round := 0; round < 4; round++ {
		db, err := Open(fs, dbDir, smallOpts())
		if err != nil {
			t.Fatalf("seed %d round %d: open: %v", seed, round, err)
		}
		got := state(t, db)
		match := -1
		for i := len(history) - 1; i >= durable; i-- {
			if reflect.DeepEqual(got, history[i]) {
				match = i
				break
			}
		}
		if match < 0 {
			t.Fatalf("seed %d round %d: recovered state matches no allowed prefix", seed, round)
		}
		history, durable = history[:match+1], match
		if err := db.checkLevels(); err != nil {
			t.Fatalf("seed %d round %d: %v", seed, round, err)
		}

		type pinned struct {
			s *Snapshot
			h int
		}
		var snaps []pinned
		fs.CrashAfter(rng.IntN(400))
		for i := 0; i < 80; i++ {
			b, next := randomBatch(rng, history[len(history)-1], 25, 1+rng.IntN(5))
			err := db.Apply(b)
			history = append(history, next)
			if err != nil {
				break
			}
			durable = len(history) - 1
			if rng.IntN(10) == 0 {
				snaps = append(snaps, pinned{db.NewSnapshot(), len(history) - 1})
			}
			if len(snaps) > 0 && rng.IntN(8) == 0 {
				p := snaps[rng.IntN(len(snaps))]
				checkSnapshot(t, p.s, history[p.h], 25, fmt.Sprintf("seed %d round %d", seed, round))
			}
			if len(snaps) > 0 && rng.IntN(12) == 0 {
				j := rng.IntN(len(snaps))
				snaps[j].s.Release()
				snaps = slices.Delete(snaps, j, j+1)
			}
		}
		m := db.Metrics()
		compactions += m.Compactions
		for l := 2; l < numLevels; l++ {
			deepTables += m.FilesPerLevel[l]
		}
		fs.Crash()
		fs.Restart(vfs.RestartOptions{Tear: rng.IntN(2) == 0})
	}
	return compactions, deepTables
}

// T9.8: the full model test, 10,000 sequences.
func TestCrashModelCompaction(t *testing.T) {
	n := 10000
	if testing.Short() {
		n = 1000
	}
	total, deep := 0, 0
	for seed := uint64(1); seed <= uint64(n); seed++ {
		c, d := crashSequenceSnap(t, seed)
		total, deep = total+c, deep+d
	}
	t.Logf("%d sequences: %d compactions; %d tables seen at L2 or deeper", n, total, deep)
	if total < n || deep < n/10 {
		t.Fatalf("only %d compactions and %d deep tables in %d sequences", total, deep, n)
	}
}

// T9.9: delete every key and compact fully: the space comes back.
func TestDeleteEverything(t *testing.T) {
	fs := newFS(1)
	db, err := Open(fs, dbDir, Options{MemtableSize: 256 << 10, BaseLevelSize: 1 << 20, TableSize: 256 << 10})
	must(t, err)
	val := []byte(strings.Repeat("x", 100))
	for i := 0; i < 30000; i += 100 {
		b := &Batch{}
		for j := i; j < i+100; j++ {
			b.Put([]byte(fmt.Sprintf("key%06d", j)), val)
		}
		must(t, db.Apply(b))
	}
	full := diskUsage(t, fs, dbDir, dbDir+"/wal")
	for i := 0; i < 30000; i += 100 {
		b := &Batch{}
		for j := i; j < i+100; j++ {
			b.Delete([]byte(fmt.Sprintf("key%06d", j)))
		}
		must(t, db.Apply(b))
	}
	must(t, db.CompactAll())
	empty := diskUsage(t, fs, dbDir, dbDir+"/wal")
	t.Logf("disk usage: %d bytes full, %d bytes after deleting everything and compacting", full, empty)
	if full < 3<<20 || empty >= 1<<20 {
		t.Fatalf("disk usage %d full, %d after; want at least 3 MB, then under 1 MB", full, empty)
	}
	if got := state(t, db); len(got) != 0 {
		t.Fatalf("%d keys left", len(got))
	}
}

// T9.10: a point read looks at most at every L0 table plus one table per
// deeper level, and the bloom filters skip most tables for absent keys.
func TestReadAmplification(t *testing.T) {
	fs, db, model := setupCompactable(t)
	_ = fs
	m := db.Metrics()
	if m.FilesPerLevel[0] < 2 || m.FilesPerLevel[1] == 0 || m.FilesPerLevel[2] == 0 {
		t.Fatalf("setup: files per level %v", m.FilesPerLevel)
	}
	bound := m.FilesPerLevel[0] + numLevels - 1
	for i := 0; i < 30; i++ {
		v, ok, err := db.Get(key(i))
		must(t, err)
		if want, wantOK := model[string(key(i))]; ok != wantOK || string(v) != want {
			t.Fatalf("Get(%s) wrong", key(i))
		}
		if got := db.Metrics().LastReadTables; got > bound {
			t.Fatalf("Get(%s) looked at %d tables, bound %d", key(i), got, bound)
		}
	}
	before := db.Metrics()
	for i := 0; i < 1000; i++ {
		if _, ok, _ := db.Get([]byte(fmt.Sprintf("k%03d-absent", i%30))); ok {
			t.Fatal("found an absent key")
		}
	}
	after := db.Metrics()
	skips, probes := after.BloomSkips-before.BloomSkips, after.TablesProbed-before.TablesProbed
	t.Logf("absent keys: %d table probes, %d skipped by the bloom filter", probes, skips)
	if skips < probes*9/10 {
		t.Fatalf("bloom skipped only %d of %d probes", skips, probes)
	}
}

// T9.12: write amplification on a case small enough to compute by hand.
func TestWriteAmplification(t *testing.T) {
	db, err := Open(newFS(1), dbDir, Options{})
	must(t, err)
	b := &Batch{}
	b.Put([]byte("a"), []byte("xyz"))
	must(t, db.Apply(b))
	must(t, db.Flush())
	m := db.Metrics()
	// User bytes: key 1 + value 3 = 4.
	// WAL: record header 9 + batch (seq 8, count 4, kind 1, key len 1,
	// key 1, value len 1, value 3 = 19) = 28.
	// Table: data block (key len 1, key 1, seq 1, kind 1, value len 1,
	// value 3 = 8, CRC 4) 12 + filter (64 bits = 8 bytes, probe count 1,
	// CRC 4) 13 + index (last key 4, offset 1, length 1, CRC 4) 10 +
	// footer 40 = 75.
	if m.UserBytes != 4 || m.WALBytes != 28 || m.FlushBytes != 75 || m.CompactionBytes != 0 {
		t.Fatalf("metrics %+v", m)
	}
	if wa := m.WriteAmp(); wa != (28.0+75.0)/4.0 {
		t.Fatalf("write amplification %v, want 25.75", wa)
	}
}

// The numbers behind "what is my write amplification": 200,000 random
// overwrites of 20,000 keys with 100-byte values, scaled-down sizes (64 KiB
// memtable, 256 KiB L1) so several levels fill.
func TestAmplificationReport(t *testing.T) {
	if testing.Short() {
		t.Skip("report only")
	}
	db, err := Open(newFS(1), dbDir, Options{MemtableSize: 64 << 10, BaseLevelSize: 256 << 10, TableSize: 64 << 10, NoSync: true})
	must(t, err)
	rng := rand.New(rand.NewPCG(12, 12))
	val := make([]byte, 100)
	for i := 0; i < 200000; i += 10 {
		b := &Batch{}
		for j := 0; j < 10; j++ {
			b.Put([]byte(fmt.Sprintf("key%05d", rng.IntN(20000))), val)
		}
		must(t, db.Apply(b))
	}
	m := db.Metrics()
	sa, err := db.SpaceAmp()
	must(t, err)
	t.Logf("write amp %.2f (WAL %.2f, flush %.2f, compaction %.2f); space amp %.2f; %d flushes, %d compactions; files per level %v",
		m.WriteAmp(), float64(m.WALBytes)/float64(m.UserBytes), float64(m.FlushBytes)/float64(m.UserBytes),
		float64(m.CompactionBytes)/float64(m.UserBytes), sa, m.Flushes, m.Compactions, m.FilesPerLevel)
	if m.WriteAmp() > 30 || sa > 3 {
		t.Fatalf("write amp %.2f or space amp %.2f out of the expected range", m.WriteAmp(), sa)
	}
}

// crashSequenceIncremental is the full model test with compaction done a
// few hundred bytes at a time between writes (MaintainSome, A5), so writes,
// flushes, snapshots and crashes all land in the middle of compactions.
func crashSequenceIncremental(t *testing.T, seed uint64) (jobsMidway int) {
	rng := rand.New(rand.NewPCG(seed, 12))
	fs := newFS(seed)
	opts := smallOpts()
	opts.ManualMaintenance = true
	history := []map[string]string{{}}
	durable := 0
	for round := 0; round < 4; round++ {
		db, err := Open(fs, dbDir, opts)
		if err != nil {
			t.Fatalf("seed %d round %d: open: %v", seed, round, err)
		}
		got := state(t, db)
		match := -1
		for i := len(history) - 1; i >= durable; i-- {
			if reflect.DeepEqual(got, history[i]) {
				match = i
				break
			}
		}
		if match < 0 {
			t.Fatalf("seed %d round %d: recovered state matches no allowed prefix", seed, round)
		}
		history, durable = history[:match+1], match
		type pinned struct {
			s *Snapshot
			h int
		}
		var snaps []pinned
		fs.CrashAfter(rng.IntN(400))
	writes:
		for i := 0; i < 80; i++ {
			b, next := randomBatch(rng, history[len(history)-1], 25, 1+rng.IntN(5))
			for {
				err := db.Apply(b)
				if errors.Is(err, ErrWriteStall) {
					if _, err := db.MaintainSome(math.MaxInt64); err != nil {
						history = append(history, next) // it may not have landed, but cannot have half-landed
						break writes
					}
					continue
				}
				history = append(history, next)
				if err != nil {
					break writes
				}
				break
			}
			durable = len(history) - 1
			if _, err := db.MaintainSome(int64(100 + rng.IntN(600))); err != nil {
				break
			}
			if db.job != nil {
				jobsMidway++
			}
			if err := db.checkLevels(); err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
			if rng.IntN(10) == 0 {
				snaps = append(snaps, pinned{db.NewSnapshot(), len(history) - 1})
			}
			if len(snaps) > 0 && rng.IntN(6) == 0 {
				p := snaps[rng.IntN(len(snaps))]
				checkSnapshot(t, p.s, history[p.h], 25, fmt.Sprintf("seed %d round %d", seed, round))
			}
			if rng.IntN(15) == 0 {
				if got := state(t, db); !reflect.DeepEqual(got, history[len(history)-1]) {
					t.Fatalf("seed %d: state differs from the model mid-compaction", seed)
				}
			}
		}
		fs.Crash()
		fs.Restart(vfs.RestartOptions{Tear: rng.IntN(2) == 0})
	}
	return jobsMidway
}

// A5: the crash model test with incremental compaction.
func TestIncrementalCompactionModel(t *testing.T) {
	n := 5000
	if testing.Short() {
		n = 500
	}
	midway := 0
	for seed := uint64(1); seed <= uint64(n); seed++ {
		midway += crashSequenceIncremental(t, seed)
	}
	t.Logf("%d sequences; a compaction was in progress after %d of the writes", n, midway)
	if midway < n {
		t.Fatalf("compactions were rarely in progress (%d times in %d sequences)", midway, n)
	}
}
