package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"sort"
	"testing"

	"github.com/jsm05/quorum/internal/vfs"
)

const dbDir = "db"

func newFS(seed uint64) *vfs.CrashFS { return vfs.NewCrashFS(rand.New(rand.NewPCG(seed, 5))) }

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func key(i int) []byte { return []byte(fmt.Sprintf("k%03d", i)) }

// state reads the whole visible state through the iterator.
func state(t testing.TB, db *DB) map[string]string {
	t.Helper()
	out := map[string]string{}
	var prev []byte
	for it := db.NewIterator(); it.Valid(); it.Next() {
		if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
			t.Fatalf("iterator out of order: %q then %q", prev, it.Key())
		}
		prev = append([]byte(nil), it.Key()...)
		out[string(it.Key())] = string(it.Value())
	}
	return out
}

// checkGets compares Get on every key in the key space with the model.
func checkGets(t testing.TB, db *DB, model map[string]string, keys int) {
	t.Helper()
	for i := 0; i < keys; i++ {
		v, ok, err := db.Get(key(i))
		must(t, err)
		want, wantOK := model[string(key(i))]
		if ok != wantOK || (ok && string(v) != want) {
			t.Fatalf("Get(%s) = %q, %v; want %q, %v", key(i), v, ok, want, wantOK)
		}
	}
}

// randomBatch returns a batch and applies it to a copy of the model.
func randomBatch(rng *rand.Rand, model map[string]string, keys int, n int) (*Batch, map[string]string) {
	next := maps(model)
	b := &Batch{}
	for i := 0; i < n; i++ {
		k := key(rng.IntN(keys))
		if rng.IntN(4) == 0 {
			b.Delete(k)
			delete(next, string(k))
		} else {
			v := fmt.Sprintf("v%d", rng.Int64N(1e9))
			b.Put(k, []byte(v))
			next[string(k)] = v
		}
	}
	return b, next
}

func maps(m map[string]string) map[string]string {
	c := make(map[string]string, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// T7.1: batch encoding round trip.
func TestBatchCodec(t *testing.T) {
	b := &Batch{}
	b.Put([]byte("a"), []byte("1"))
	b.Delete([]byte("b"))
	b.Put([]byte(""), []byte(""))
	seq, ops, err := decodeBatch(encodeBatch(42, b))
	if err != nil || seq != 42 || !reflect.DeepEqual(normalize(ops), normalize(b.ops)) {
		t.Fatalf("round trip: seq %d ops %+v err %v", seq, ops, err)
	}
	for _, bad := range [][]byte{nil, {1, 2, 3}, append(encodeBatch(1, b), 9)} {
		if _, _, err := decodeBatch(bad); err == nil {
			t.Fatalf("decoded garbage %v without error", bad)
		}
	}
}

func normalize(ops []batchOp) []batchOp {
	out := make([]batchOp, len(ops))
	for i, o := range ops {
		out[i] = batchOp{kind: o.kind, key: append([]byte{}, o.key...), value: append([]byte{}, o.value...)}
	}
	return out
}

func FuzzDecodeBatch(f *testing.F) {
	b := &Batch{}
	b.Put([]byte("k"), []byte("v"))
	f.Add(encodeBatch(7, b))
	f.Fuzz(func(t *testing.T, data []byte) {
		decodeBatch(data) // must not panic
	})
}

// T7.2: the skip list orders by user key ascending, then sequence
// descending, and seeks to the first entry for a key.
func TestSkiplist(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 1))
	s := newSkiplist(1)
	var all []ikey
	for i := 0; i < 2000; i++ {
		k := ikey{ukey: key(rng.IntN(100)), seq: uint64(i + 1), kind: Kind(rng.IntN(2))}
		s.insert(k, []byte{byte(i)})
		all = append(all, k)
	}
	sort.Slice(all, func(i, j int) bool { return less(all[i], all[j]) })
	var got []ikey
	for it := s.iter(); it.valid(); it.next() {
		got = append(got, it.key())
	}
	if len(got) != len(all) {
		t.Fatalf("iterated %d entries, inserted %d", len(got), len(all))
	}
	for i := range all {
		if !bytes.Equal(got[i].ukey, all[i].ukey) || got[i].seq != all[i].seq {
			t.Fatalf("entry %d: %s/%d, want %s/%d", i, got[i].ukey, got[i].seq, all[i].ukey, all[i].seq)
		}
	}
	it := s.iter()
	it.seekGE(key(50))
	if !it.valid() || !bytes.Equal(it.key().ukey, key(50)) {
		t.Fatalf("seekGE(k050) landed on %s", it.key().ukey)
	}
	newest := uint64(0)
	for _, k := range all {
		if bytes.Equal(k.ukey, key(50)) && k.seq > newest {
			newest = k.seq
		}
	}
	if it.key().seq != newest {
		t.Fatalf("seekGE gave seq %d, want the newest %d", it.key().seq, newest)
	}
}

func less(a, b ikey) bool {
	if c := bytes.Compare(a.ukey, b.ukey); c != 0 {
		return c < 0
	}
	return a.seq > b.seq
}

// T7.3: the engine against a map, 100,000 operations, no crashes.
func TestEngineMatchesMap(t *testing.T) {
	fs := newFS(1)
	db, err := Open(fs, dbDir, Options{})
	must(t, err)
	rng := rand.New(rand.NewPCG(2, 2))
	model := map[string]string{}
	ops := 0
	for ops < 100_000 {
		n := 1 + rng.IntN(10)
		var b *Batch
		b, model = randomBatch(rng, model, 200, n)
		must(t, db.Apply(b))
		ops += n
	}
	checkGets(t, db, model, 200)
	if got := state(t, db); !reflect.DeepEqual(got, model) {
		t.Fatalf("iterator state differs from the model (%d vs %d keys)", len(got), len(model))
	}
}

// T7.7: a deleted key is gone for Get and for the iterator; SeekGE works.
func TestDeleteAndSeek(t *testing.T) {
	db, err := Open(newFS(1), dbDir, Options{})
	must(t, err)
	b := &Batch{}
	b.Put([]byte("a"), []byte("1"))
	b.Put([]byte("b"), []byte("2"))
	b.Put([]byte("c"), []byte("3"))
	must(t, db.Apply(b))
	b = &Batch{}
	b.Delete([]byte("b"))
	must(t, db.Apply(b))
	if _, ok, _ := db.Get([]byte("b")); ok {
		t.Fatal("deleted key still found")
	}
	if got := state(t, db); !reflect.DeepEqual(got, map[string]string{"a": "1", "c": "3"}) {
		t.Fatalf("state %v", got)
	}
	it := db.NewIterator()
	it.SeekGE([]byte("b"))
	if !it.Valid() || string(it.Key()) != "c" {
		t.Fatalf("SeekGE(b) landed on %q", it.Key())
	}
}

// crashSequence runs one random sequence of batches with crashes. In sync
// mode, after each restart the state is the model after every batch whose
// Apply returned, possibly plus the one that failed. In no-sync mode it is
// the model after some prefix of the applied batches.
func crashSequence(t *testing.T, seed uint64, opts Options) {
	crashSequenceN(t, seed, opts, 15, 30)
}

// crashStats counts what a crash sequence exercised.
type crashStats struct{ flushes, opens int }

// crashSequenceN is crashSequence with up to batches batches per round and
// a crash point within the first window filesystem operations.
func crashSequenceN(t *testing.T, seed uint64, opts Options, batches, window int) crashStats {
	var st crashStats
	rng := rand.New(rand.NewPCG(seed, 3))
	fs := newFS(seed)
	var history []map[string]string // history[i] = state after i batches
	history = append(history, map[string]string{})
	durable := 0 // sync mode: batches known durable

	for round := 0; round < 4; round++ {
		db, err := Open(fs, dbDir, opts)
		if err != nil {
			t.Fatalf("seed %d round %d: open: %v", seed, round, err)
		}
		got := state(t, db)
		match := -1
		for i := len(history) - 1; i >= 0; i-- {
			if reflect.DeepEqual(got, history[i]) {
				match = i
				break
			}
		}
		if match < 0 || (!opts.NoSync && match < durable) {
			t.Fatalf("seed %d round %d: recovered state matches no allowed prefix (durable %d of %d)", seed, round, durable, len(history)-1)
		}
		history = history[:match+1]
		durable = match
		st.opens++

		fs.CrashAfter(rng.IntN(window))
		for i := 0; i < batches; i++ {
			b, next := randomBatch(rng, history[len(history)-1], 20, 1+rng.IntN(5))
			err := db.Apply(b)
			history = append(history, next) // it may have landed even on error
			if err != nil {
				break
			}
			if !opts.NoSync {
				durable = len(history) - 1
			}
		}
		st.flushes += db.flushes
		fs.Crash()
		fs.Restart(vfs.RestartOptions{Tear: rng.IntN(2) == 0})
	}
	return st
}

// T7.4: sync mode with crashes, 10,000 sequences.
func TestCrashModelSync(t *testing.T) {
	n := 10000
	if testing.Short() {
		n = 1000
	}
	for seed := uint64(1); seed <= uint64(n); seed++ {
		crashSequence(t, seed, Options{})
	}
}

// T7.5: no-sync mode: the recovered state is always a prefix.
func TestCrashModelNoSync(t *testing.T) {
	n := 2000
	if testing.Short() {
		n = 200
	}
	for seed := uint64(1); seed <= uint64(n); seed++ {
		crashSequence(t, seed, Options{NoSync: true})
	}
}

// T7.6: crash at every disk operation of one Apply: the batch is there in
// full or not at all.
func TestCrashDuringApply(t *testing.T) {
	big := &Batch{}
	for i := 0; i < 50; i++ {
		big.Put(key(i), []byte("new"))
	}
	for k := 0; k < 10; k++ {
		fs := newFS(1)
		db, err := Open(fs, dbDir, Options{})
		must(t, err)
		base := &Batch{}
		for i := 0; i < 50; i++ {
			base.Put(key(i), []byte("old"))
		}
		must(t, db.Apply(base))
		fs.CrashAfter(k)
		err = db.Apply(big)
		fs.Crash()
		fs.Restart(vfs.RestartOptions{Tear: true})
		db, err2 := Open(fs, dbDir, Options{})
		must(t, err2)
		got := state(t, db)
		vals := map[string]bool{}
		for _, v := range got {
			vals[v] = true
		}
		if len(got) != 50 || len(vals) != 1 {
			t.Fatalf("crash after %d ops (apply err %v): mixed state %v", k, err, slices.Collect(func(yield func(string) bool) {
				for v := range vals {
					if !yield(v) {
						return
					}
				}
			}))
		}
	}
}

func TestClosedDB(t *testing.T) {
	db, err := Open(newFS(1), dbDir, Options{})
	must(t, err)
	must(t, db.Close())
	if err := db.Apply(&Batch{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Apply after Close: %v, want ErrClosed", err)
	}
}

// T7.8: baseline numbers (go test -bench . ./internal/lsm/).
func BenchmarkApplySync(b *testing.B)   { benchApply(b, Options{}) }
func BenchmarkApplyNoSync(b *testing.B) { benchApply(b, Options{NoSync: true}) }

func benchApply(b *testing.B, opts Options) {
	db, err := Open(newFS(1), dbDir, opts)
	must(b, err)
	val := bytes.Repeat([]byte("x"), 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := &Batch{}
		batch.Put(key(i%10000), val)
		must(b, db.Apply(batch))
	}
}

func BenchmarkGet(b *testing.B) {
	db, err := Open(newFS(1), dbDir, Options{NoSync: true})
	must(b, err)
	for i := 0; i < 10000; i++ {
		batch := &Batch{}
		batch.Put(key(i), []byte("v"))
		must(b, db.Apply(batch))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Get(key(i % 10000))
	}
}

// The same on the real filesystem, so fsync costs what a disk costs.
func BenchmarkApplySyncOSFS(b *testing.B) {
	db, err := Open(vfs.NewOSFS(b.TempDir()), dbDir, Options{})
	must(b, err)
	val := bytes.Repeat([]byte("x"), 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := &Batch{}
		batch.Put(key(i%10000), val)
		must(b, db.Apply(batch))
	}
}
