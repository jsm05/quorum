package lsm

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jsm05/quorum/internal/vfs"
)

// recFS logs the operations that change durable state, so a test can check
// their order.
type recFS struct {
	vfs.FS
	log []string
}

type recFile struct {
	vfs.File
	fs   *recFS
	name string
}

func (r *recFS) wrap(name string, f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return &recFile{File: f, fs: r, name: name}, nil
}
func (r *recFS) Create(name string) (vfs.File, error) {
	f, err := r.FS.Create(name)
	return r.wrap(name, f, err)
}
func (r *recFS) OpenAppend(name string) (vfs.File, error) {
	f, err := r.FS.OpenAppend(name)
	return r.wrap(name, f, err)
}
func (r *recFS) Remove(name string) error {
	r.log = append(r.log, "remove "+name)
	return r.FS.Remove(name)
}
func (r *recFS) Rename(a, b string) error {
	r.log = append(r.log, "rename "+a+" "+b)
	return r.FS.Rename(a, b)
}
func (r *recFS) SyncDir(d string) error {
	r.log = append(r.log, "syncdir "+d)
	return r.FS.SyncDir(d)
}
func (f *recFile) Sync() error {
	f.fs.log = append(f.fs.log, "sync "+f.name)
	return f.File.Sync()
}

// index returns the position of the first (or last) log line with prefix.
func logIndex(log []string, prefix string, last bool) int {
	at := -1
	for i, l := range log {
		if strings.HasPrefix(l, prefix) {
			at = i
			if !last {
				break
			}
		}
	}
	return at
}

func fill(t testing.TB, db *DB, rng *rand.Rand, model map[string]string, batches, keys int) map[string]string {
	t.Helper()
	for i := 0; i < batches; i++ {
		var b *Batch
		b, model = randomBatch(rng, model, keys, 1+rng.IntN(5))
		must(t, db.Apply(b))
	}
	return model
}

type version struct {
	key   ikey
	value string
}

func versions(t testing.TB, it internalIter) []version {
	t.Helper()
	var out []version
	for ; it.valid(); it.next() {
		out = append(out, version{ikey{ukey: slices.Clone(it.key().ukey), seq: it.key().seq, kind: it.key().kind}, string(it.value())})
	}
	must(t, it.err())
	return out
}

// T8.7: a flushed table holds exactly the memtable's versions, and the WAL
// segment is removed only after the manifest edit naming the table is
// fsynced.
func TestFlush(t *testing.T) {
	fs := &recFS{FS: newFS(1)}
	db, err := Open(fs, dbDir, Options{})
	must(t, err)
	rng := rand.New(rand.NewPCG(1, 1))
	model := fill(t, db, rng, map[string]string{}, 300, 50)
	before := versions(t, db.mem.iter())

	fs.log = nil
	must(t, db.Flush())
	if len(db.levels[0]) != 1 || db.mem.count != 0 {
		t.Fatalf("after flush: %d tables, %d memtable entries", len(db.levels[0]), db.mem.count)
	}
	if after := versions(t, db.levels[0][0].t.iter()); !reflect.DeepEqual(after, before) {
		t.Fatalf("table has %d versions, memtable had %d", len(after), len(before))
	}
	checkGets(t, db, model, 50)

	tableSync := logIndex(fs.log, "sync db/000", false)
	dirSync := slices.Index(fs.log, "syncdir db")
	manifestSync := logIndex(fs.log, "sync db/MANIFEST-", true)
	walRemove := logIndex(fs.log, "remove db/wal/", false)
	if tableSync < 0 || dirSync < tableSync || manifestSync < dirSync || walRemove < manifestSync {
		t.Fatalf("flush did durable steps out of order:\n%s", strings.Join(fs.log, "\n"))
	}

	// Reopen: everything is still there, served from the table.
	must(t, db.Close())
	db, err = Open(fs, dbDir, Options{})
	must(t, err)
	checkGets(t, db, model, 50)
	if got := state(t, db); !reflect.DeepEqual(got, model) {
		t.Fatal("state after reopen differs from the model")
	}
}

// T8.11: the same key overwritten across 5 flushes, then deleted.
func TestOverwriteAcrossFlushes(t *testing.T) {
	fs := newFS(1)
	db, err := Open(fs, dbDir, Options{ManualMaintenance: true})
	must(t, err)
	for i := 0; i < 5; i++ {
		b := &Batch{}
		b.Put([]byte("k"), []byte(fmt.Sprintf("v%d", i)))
		b.Put([]byte(fmt.Sprintf("other%d", i)), []byte("x"))
		must(t, db.Apply(b))
		must(t, db.Flush())
	}
	if len(db.levels[0]) != 5 {
		t.Fatalf("%d tables, want 5", len(db.levels[0]))
	}
	get := func(want string) {
		t.Helper()
		v, ok, err := db.Get([]byte("k"))
		must(t, err)
		if want == "" && ok || want != "" && string(v) != want {
			t.Fatalf("Get(k) = %q %v, want %q", v, ok, want)
		}
	}
	get("v4")
	b := &Batch{}
	b.Delete([]byte("k"))
	must(t, db.Apply(b))
	get("") // tombstone in the memtable hides 5 tables
	must(t, db.Flush())
	get("") // and in the newest table
	must(t, db.Close())
	db, err = Open(fs, dbDir, Options{ManualMaintenance: true})
	must(t, err)
	get("")
	if got := state(t, db); len(got) != 5 || got["k"] != "" {
		t.Fatalf("state %v", got)
	}
}

// T7.3 again with a 4 KiB memtable, so reads cross many tables.
func TestEngineMatchesMapFlushing(t *testing.T) {
	db, err := Open(newFS(1), dbDir, Options{MemtableSize: 4096})
	must(t, err)
	rng := rand.New(rand.NewPCG(2, 2))
	model := map[string]string{}
	for round := 0; round < 20; round++ {
		model = fill(t, db, rng, model, 100, 200)
		checkGets(t, db, model, 200)
		if got := state(t, db); !reflect.DeepEqual(got, model) {
			t.Fatalf("round %d: state differs from the model", round)
		}
	}
	if m := db.Metrics(); m.Flushes < 10 || m.Compactions == 0 {
		t.Fatalf("%d flushes, %d compactions: the limits are not kicking in", m.Flushes, m.Compactions)
	}
}

// setupFlushable builds a DB with one table and data in the memtable, the
// same way every time, and returns it with its model.
func setupFlushable(t *testing.T) (*vfs.CrashFS, *DB, map[string]string) {
	fs := newFS(1)
	db, err := Open(fs, dbDir, Options{})
	must(t, err)
	rng := rand.New(rand.NewPCG(7, 7))
	model := fill(t, db, rng, map[string]string{}, 40, 30)
	must(t, db.Flush())
	model = fill(t, db, rng, model, 40, 30)
	return fs, db, model
}

// recoverAndCheck restarts fs (torn or not), opens, and compares with model.
func recoverAndCheck(t *testing.T, fs *vfs.CrashFS, tear bool, model map[string]string, what string) {
	t.Helper()
	fs.Crash()
	fs.Restart(vfs.RestartOptions{Tear: tear})
	db, err := Open(fs, dbDir, Options{})
	if err != nil {
		t.Fatalf("%s: open after crash: %v", what, err)
	}
	if got := state(t, db); !reflect.DeepEqual(got, model) {
		t.Fatalf("%s: recovered state differs from the model (%d vs %d keys)", what, len(got), len(model))
	}
	checkGets(t, db, model, 30)
	// The recovered DB must keep working.
	b := &Batch{}
	b.Put([]byte("after"), []byte("crash"))
	must(t, db.Apply(b))
	must(t, db.Flush())
	must(t, db.Close())
	db, err = Open(fs, dbDir, Options{})
	must(t, err)
	if v, ok, _ := db.Get([]byte("after")); !ok || string(v) != "crash" {
		t.Fatalf("%s: write after recovery lost", what)
	}
}

// T8.8: crash at every filesystem operation of one flush. A flush does not
// change the logical state, so recovery must give the model either way.
func TestCrashDuringFlush(t *testing.T) {
	fs, db, _ := setupFlushable(t)
	start := fs.Ops()
	must(t, db.Flush())
	ops := fs.Ops() - start
	if ops < 6 {
		t.Fatalf("a flush took only %d filesystem operations", ops)
	}
	for k := 0; k <= ops; k++ {
		for _, tear := range []bool{false, true} {
			fs, db, model := setupFlushable(t)
			fs.CrashAfter(k)
			_ = db.Flush() // fails at the crash point (or succeeds for k = ops)
			recoverAndCheck(t, fs, tear, model, fmt.Sprintf("crash after %d of %d flush ops (tear %v)", k, ops, tear))
		}
	}
}

// Crash at every filesystem operation of Open. Open flushes what it
// recovered from the WAL, starts a new manifest, switches CURRENT to it and
// deletes the old WAL segments: B14 lives here.
func TestCrashDuringOpen(t *testing.T) {
	setup := func() (*vfs.CrashFS, map[string]string) {
		fs, db, model := setupFlushable(t)
		must(t, db.Close())
		return fs, model
	}
	fs, _ := setup()
	start := fs.Ops()
	db, err := Open(fs, dbDir, Options{})
	must(t, err)
	ops := fs.Ops() - start
	must(t, db.Close())
	if ops < 8 {
		t.Fatalf("open took only %d filesystem operations", ops)
	}
	for k := 0; k <= ops; k++ {
		for _, tear := range []bool{false, true} {
			fs, model := setup()
			fs.CrashAfter(k)
			if db, err := Open(fs, dbDir, Options{}); err == nil {
				db.Close()
			}
			recoverAndCheck(t, fs, tear, model, fmt.Sprintf("crash after %d of %d open ops (tear %v)", k, ops, tear))
		}
	}
}

// T8.9: the crash model test with a 4 KiB memtable, so flushes and reopen
// flushes happen throughout.
func TestCrashModelFlushing(t *testing.T) {
	n := 10000
	if testing.Short() {
		n = 1000
	}
	var total crashStats
	for seed := uint64(1); seed <= uint64(n); seed++ {
		st := crashSequenceN(t, seed, Options{MemtableSize: 4096}, 60, 160)
		total.flushes += st.flushes
		total.opens += st.opens
	}
	t.Logf("%d sequences: %d memtable flushes, %d recoveries (each flushes what the WAL held)", n, total.flushes, total.opens)
	if total.flushes < n/10 {
		t.Fatalf("only %d flushes in %d sequences: the 4 KiB limit is barely exercised", total.flushes, n)
	}
}

// T8.10: manifest replay, a missing or corrupt CURRENT, and stray files.
func TestManifest(t *testing.T) {
	newDB := func() (*vfs.CrashFS, map[string]string) {
		fs := newFS(1)
		db, err := Open(fs, dbDir, Options{})
		must(t, err)
		rng := rand.New(rand.NewPCG(3, 3))
		model := fill(t, db, rng, map[string]string{}, 50, 30)
		must(t, db.Flush())
		model = fill(t, db, rng, model, 50, 30)
		must(t, db.Flush())
		must(t, db.Close())
		return fs, model
	}
	write := func(fs vfs.FS, name, data string) {
		f, err := fs.Create(name)
		must(t, err)
		_, err = f.Write([]byte(data))
		must(t, err)
		must(t, f.Sync())
		must(t, f.Close())
		must(t, fs.SyncDir(dbDir))
	}

	t.Run("replay", func(t *testing.T) {
		fs, model := newDB()
		for i := 0; i < 3; i++ {
			db, err := Open(fs, dbDir, Options{})
			must(t, err)
			if got := state(t, db); !reflect.DeepEqual(got, model) {
				t.Fatalf("reopen %d: state differs", i)
			}
			if len(db.levels[0]) != 2 {
				t.Fatalf("reopen %d: %d tables, want 2", i, len(db.levels[0]))
			}
			must(t, db.Close())
		}
	})
	t.Run("missing CURRENT", func(t *testing.T) {
		fs, _ := newDB()
		must(t, fs.Remove(dbDir+"/CURRENT"))
		if _, err := Open(fs, dbDir, Options{}); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "CURRENT") {
			t.Fatalf("err = %v, want ErrCorrupt naming CURRENT", err)
		}
	})
	for name, data := range map[string]string{
		"garbage CURRENT":           "not a manifest name",
		"CURRENT without newline":   "MANIFEST-000001",
		"CURRENT names no manifest": "MANIFEST-999999\n",
	} {
		t.Run(name, func(t *testing.T) {
			fs, _ := newDB()
			write(fs, dbDir+"/CURRENT", data)
			if _, err := Open(fs, dbDir, Options{}); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
		})
	}
	t.Run("stray files removed", func(t *testing.T) {
		fs, model := newDB()
		for _, name := range []string{"000099.sst", "MANIFEST-000077", "CURRENT.tmp"} {
			write(fs, dbDir+"/"+name, "junk")
		}
		write(fs, dbDir+"/NOTES.txt", "not ours: left alone")
		db, err := Open(fs, dbDir, Options{})
		must(t, err)
		if got := state(t, db); !reflect.DeepEqual(got, model) {
			t.Fatal("state differs")
		}
		names, err := fs.List(dbDir)
		must(t, err)
		for _, n := range names {
			if n == "000099.sst" || n == "MANIFEST-000077" || n == "CURRENT.tmp" {
				t.Fatalf("stray file %s survived open (dir: %v)", n, names)
			}
		}
		if !slices.Contains(names, "NOTES.txt") {
			t.Fatalf("open removed a file it does not own (dir: %v)", names)
		}
	})
}

// Reads that go through 10 tables: a key in the oldest table, and an
// absent key (each table's bloom filter should answer without a block read).
func benchTables(b *testing.B) *DB {
	db, err := Open(newFS(1), dbDir, Options{})
	must(b, err)
	for tbl := 0; tbl < 10; tbl++ {
		batch := &Batch{}
		for i := 0; i < 1000; i++ {
			batch.Put([]byte(fmt.Sprintf("t%02d-%04d", tbl, i)), []byte("value"))
		}
		must(b, db.Apply(batch))
		must(b, db.Flush())
	}
	return db
}

func BenchmarkGetOldestTable(b *testing.B) {
	db := benchTables(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, _ := db.Get([]byte(fmt.Sprintf("t00-%04d", i%1000))); !ok {
			b.Fatal("missing")
		}
	}
}

func BenchmarkGetAbsent(b *testing.B) {
	db := benchTables(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, _ := db.Get([]byte(fmt.Sprintf("absent-%d", i))); ok {
			b.Fatal("found")
		}
	}
}
