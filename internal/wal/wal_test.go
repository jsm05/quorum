package wal

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/jsm05/quorum/internal/vfs"
)

const dir = "wal"

func newFS(seed uint64) *vfs.CrashFS {
	return vfs.NewCrashFS(rand.New(rand.NewPCG(seed, 7)))
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func rec(i int) Record {
	return Record{Type: TypeEntry, Data: []byte(fmt.Sprintf("record-%04d", i))}
}

// writeN opens a fresh WAL, appends n records and syncs.
func writeN(t *testing.T, fs vfs.FS, n int, opts Options) {
	t.Helper()
	w, _, err := Open(fs, dir, opts)
	must(t, err)
	for i := 0; i < n; i++ {
		_, err := w.Append(rec(i))
		must(t, err)
	}
	must(t, w.Sync())
	must(t, w.Close())
}

func sameRecords(t *testing.T, got []Record, want []Record) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Type != want[i].Type || !bytes.Equal(got[i].Data, want[i].Data) {
			t.Fatalf("record %d = %v %q, want %v %q", i, got[i].Type, got[i].Data, want[i].Type, want[i].Data)
		}
	}
}

func recs(n int) []Record {
	out := make([]Record, n)
	for i := range out {
		out[i] = rec(i)
	}
	return out
}

// segmentBytes returns the raw bytes of every segment, oldest first.
func segmentBytes(t *testing.T, fs vfs.FS) (names []string, data [][]byte) {
	t.Helper()
	names, err := fs.List(dir)
	must(t, err)
	for _, n := range names {
		f, err := fs.Open(dir + "/" + n)
		must(t, err)
		size, err := f.Size()
		must(t, err)
		b := make([]byte, size)
		if size > 0 {
			_, err = f.ReadAt(b, 0)
			must(t, err)
		}
		must(t, f.Close())
		data = append(data, b)
	}
	return names, data
}

// writeSegment replaces one segment file with raw bytes, durably.
func writeSegment(t *testing.T, fs vfs.FS, name string, b []byte) {
	t.Helper()
	f, err := fs.Create(dir + "/" + name)
	must(t, err)
	_, err = f.Write(b)
	must(t, err)
	must(t, f.Sync())
	must(t, f.Close())
	must(t, fs.SyncDir(dir))
}

// T3.1: append and replay round trip, across segment rotation.
func TestRoundTrip(t *testing.T) {
	fs := newFS(1)
	writeN(t, fs, 200, Options{SegmentSize: 256})

	w, rp, err := Open(fs, dir, Options{SegmentSize: 256})
	must(t, err)
	sameRecords(t, rp.Records, recs(200))
	if len(w.Segments()) < 5 {
		t.Fatalf("only %d segments with a 256-byte segment size", len(w.Segments()))
	}
	if rp.TornBytes != 0 {
		t.Fatalf("TornBytes = %d on a clean log", rp.TornBytes)
	}
	// Segment numbers on records never go down.
	for i := 1; i < len(rp.Records); i++ {
		if rp.Records[i].Segment < rp.Records[i-1].Segment {
			t.Fatal("segment numbers out of order")
		}
	}
	// Appending after reopen continues the same log.
	_, err = w.Append(rec(200))
	must(t, err)
	must(t, w.Sync())
	must(t, w.Close())
	_, rp, err = Open(fs, dir, Options{SegmentSize: 256})
	must(t, err)
	sameRecords(t, rp.Records, recs(201))
}

// T3.2: cut the last record at every byte offset. Replay returns exactly the
// complete prefix, reports the torn bytes, and the log is usable afterwards.
func TestTornTailAtEveryOffset(t *testing.T) {
	clean := newFS(1)
	writeN(t, clean, 5, Options{})
	names, data := segmentBytes(t, clean)
	if len(names) != 1 {
		t.Fatalf("expected one segment, got %d", len(names))
	}
	full := data[0]
	lastLen := len(encodeForTest(rec(4)))
	lastStart := len(full) - lastLen

	for cut := lastStart; cut < len(full); cut++ {
		fs := newFS(1)
		must(t, fs.MkdirAll(dir))
		writeSegment(t, fs, names[0], full[:cut])

		w, rp, err := Open(fs, dir, Options{})
		if err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		sameRecords(t, rp.Records, recs(4))
		if rp.TornBytes != int64(cut-lastStart) {
			t.Fatalf("cut at %d: TornBytes = %d, want %d", cut, rp.TornBytes, cut-lastStart)
		}
		_, err = w.Append(rec(99))
		must(t, err)
		must(t, w.Sync())
		must(t, w.Close())
		_, rp, err = Open(fs, dir, Options{})
		must(t, err)
		sameRecords(t, rp.Records, append(recs(4), rec(99)))
	}
}

// T3.3: a bad record in a segment that is not the last one is corruption.
func TestCorruptionInOlderSegment(t *testing.T) {
	fs := newFS(1)
	writeN(t, fs, 50, Options{SegmentSize: 256})
	names, data := segmentBytes(t, fs)
	if len(names) < 3 {
		t.Fatalf("want at least 3 segments, got %d", len(names))
	}
	bad := bytes.Clone(data[0])
	bad[len(bad)-2] ^= 0xff // flip a payload byte in the first segment
	writeSegment(t, fs, names[0], bad)

	if _, _, err := Open(fs, dir, Options{SegmentSize: 256}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

// A flipped byte in the last record of the last segment fails its checksum,
// so that record is dropped as a torn tail, never returned with bad data.
// With planted bug B15 (checksum ignored) the bad record comes back, and this
// test fails.
func TestBadChecksumInLastRecordIsDropped(t *testing.T) {
	fs := newFS(1)
	writeN(t, fs, 5, Options{})
	names, data := segmentBytes(t, fs)
	bad := bytes.Clone(data[0])
	bad[len(bad)-1] ^= 0x01
	writeSegment(t, fs, names[0], bad)

	_, rp, err := Open(fs, dir, Options{})
	must(t, err)
	sameRecords(t, rp.Records, recs(4))
}

// Documented limit (RISKS R-COR-6): a bad record in the middle of the last
// segment cuts everything after it.
func TestBadRecordInMiddleOfLastSegmentCutsTheRest(t *testing.T) {
	fs := newFS(1)
	writeN(t, fs, 5, Options{})
	names, data := segmentBytes(t, fs)
	bad := bytes.Clone(data[0])
	recLen := len(encodeForTest(rec(0)))
	bad[2*recLen+headerSize] ^= 0x01 // first payload byte of record 2
	writeSegment(t, fs, names[0], bad)

	_, rp, err := Open(fs, dir, Options{})
	must(t, err)
	sameRecords(t, rp.Records, recs(2))
}

// T3.6: deleting old segments removes whole segments only, never the
// current one, and replay returns what is left.
func TestRemoveBefore(t *testing.T) {
	fs := newFS(1)
	w, _, err := Open(fs, dir, Options{SegmentSize: 256})
	must(t, err)
	segOf := make([]uint64, 60)
	for i := range segOf {
		segOf[i], err = w.Append(rec(i))
		must(t, err)
	}
	must(t, w.Sync())
	segs := w.Segments()
	cut := segs[len(segs)/2]
	must(t, w.RemoveBefore(cut))
	for _, s := range w.Segments() {
		if s < cut {
			t.Fatalf("segment %d still listed after RemoveBefore(%d)", s, cut)
		}
	}
	// Removing past the current segment keeps the current one.
	must(t, w.RemoveBefore(1<<62))
	if len(w.Segments()) != 1 {
		t.Fatalf("%d segments left, want just the current one", len(w.Segments()))
	}
	must(t, w.Close())

	_, rp, err := Open(fs, dir, Options{SegmentSize: 256})
	must(t, err)
	var want []Record
	last := segOf[len(segOf)-1]
	for i, s := range segOf {
		if s == last {
			want = append(want, rec(i))
		}
	}
	sameRecords(t, rp.Records, want)
}

// T3.4: WAL against a slice model, with random crashes. After every restart
// the log holds every record that was synced, nothing that was never
// appended, in order.
func TestCrashModel(t *testing.T) {
	sequences := 5000
	if testing.Short() {
		sequences = 500
	}
	for seq := 0; seq < sequences; seq++ {
		crashModelSequence(t, uint64(seq+1))
	}
}

func crashModelSequence(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 1))
	fs := newFS(seed)
	opts := Options{SegmentSize: int64(64 + rng.IntN(512))}

	var log []Record // what the WAL should hold, oldest first
	synced := 0      // how many of them are durable
	next := 0

	for round := 0; round < 4; round++ {
		w, rp, err := Open(fs, dir, opts)
		if err != nil {
			t.Fatalf("seed %d round %d: open: %v", seed, round, err)
		}
		// Check the model.
		got := rp.Records
		if len(got) < synced || len(got) > len(log) {
			t.Fatalf("seed %d round %d: %d records, want between %d and %d", seed, round, len(got), synced, len(log))
		}
		sameRecords(t, got, log[:len(got)])
		log = log[:len(got)]
		synced = len(got)

		// Random work, then a crash at a random point.
		fs.CrashAfter(rng.IntN(40))
		for op := 0; op < 30; op++ {
			if rng.IntN(4) == 0 {
				if w.Sync() != nil {
					break
				}
				synced = len(log)
				continue
			}
			r := Record{Type: TypeEntry, Data: bytes.Repeat([]byte{byte(next)}, 1+rng.IntN(100))}
			next++
			if _, err := w.Append(r); err != nil {
				break
			}
			log = append(log, r)
		}
		fs.Crash()
		fs.Restart(vfs.RestartOptions{Tear: rng.IntN(2) == 0})
	}
}

// T3.5: the decoder never panics on arbitrary bytes.
func FuzzReplay(f *testing.F) {
	clean := newFS(1)
	w, _, _ := Open(clean, dir, Options{})
	w.Append(rec(1), rec(2))
	w.Sync()
	names, _ := clean.List(dir)
	h, _ := clean.Open(dir + "/" + names[0])
	size, _ := h.Size()
	seed := make([]byte, size)
	h.ReadAt(seed, 0)
	f.Add(seed)
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})

	f.Fuzz(func(t *testing.T, b []byte) {
		fs := newFS(1)
		if err := fs.MkdirAll(dir); err != nil {
			t.Fatal(err)
		}
		h, _ := fs.Create(dir + "/" + segmentName(1))
		h.Write(b)
		h.Sync()
		h.Close()
		fs.SyncDir(dir)
		Open(fs, dir, Options{MaxRecord: 1 << 16}) // must not panic
	})
}

// encodeForTest returns the on-disk bytes of one record.
func encodeForTest(r Record) []byte { return appendRecord(nil, r) }
