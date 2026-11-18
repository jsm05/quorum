package lsm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"strings"
	"testing"

	"github.com/jsm05/quorum/internal/vfs"
)

// writeTable writes entries (already in internal-key order) to a table.
func writeTable(t *testing.T, fs vfs.FS, name string, keys []ikey, val func(int) []byte, blockSize int) tableInfo {
	t.Helper()
	f, err := fs.Create(name)
	must(t, err)
	w := newTableWriter(f, 10, blockSize)
	for i, k := range keys {
		must(t, w.add(k, val(i)))
	}
	info, err := w.finish()
	must(t, err)
	must(t, f.Sync())
	must(t, f.Close())
	return info
}

func seqKeys(n int) []ikey {
	keys := make([]ikey, n)
	for i := range keys {
		keys[i] = ikey{ukey: []byte(fmt.Sprintf("key%06d", i)), seq: uint64(i + 1), kind: KindPut}
	}
	return keys
}

// T8.1: table round trip: read everything, seek every key, keys that fill
// a block exactly, a value larger than a block.
func TestTableRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name      string
		n         int
		blockSize int
		val       func(int) []byte
	}{
		{"many small entries", 5000, 4096, func(i int) []byte { return []byte(fmt.Sprintf("v%d", i)) }},
		// key len 1 + key 9 + seq 1 + kind 1 + value len 1 + value 51 = 64 bytes.
		{"entries that fill a block exactly", 64, 64, func(i int) []byte { return bytes.Repeat([]byte{'x'}, 51) }},
		{"value larger than a block", 10, 128, func(i int) []byte { return bytes.Repeat([]byte{byte('a' + i)}, 1000) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := newFS(1)
			keys := seqKeys(tc.n)
			info := writeTable(t, fs, "t.sst", keys, tc.val, tc.blockSize)
			if info.Count != tc.n || string(info.Smallest) != string(keys[0].ukey) || string(info.Largest) != string(keys[tc.n-1].ukey) {
				t.Fatalf("info %+v", info)
			}
			tb, err := openTable(fs, "t.sst")
			must(t, err)
			i := 0
			for it := tb.iter(); it.valid(); it.next() {
				if string(it.key().ukey) != string(keys[i].ukey) || it.key().seq != keys[i].seq || !bytes.Equal(it.value(), tc.val(i)) {
					t.Fatalf("entry %d: %s/%d", i, it.key().ukey, it.key().seq)
				}
				i++
			}
			if i != tc.n {
				t.Fatalf("iterated %d of %d", i, tc.n)
			}
			for j, k := range keys {
				v, kind, ok, err := tb.get(k.ukey)
				if err != nil || !ok || kind != KindPut || !bytes.Equal(v, tc.val(j)) {
					t.Fatalf("get(%s): %q %v %v %v", k.ukey, v, kind, ok, err)
				}
				it := tb.iter()
				it.seekGE(k.ukey)
				if !it.valid() || string(it.key().ukey) != string(k.ukey) {
					t.Fatalf("seekGE(%s) missed", k.ukey)
				}
			}
			if _, _, ok, _ := tb.get([]byte("nope")); ok {
				t.Fatal("found a key that is not there")
			}
		})
	}
}

// T8.2: the writer refuses keys out of order.
func TestTableRejectsUnorderedKeys(t *testing.T) {
	f, err := newFS(1).Create("t.sst")
	must(t, err)
	w := newTableWriter(f, 10, 4096)
	must(t, w.add(ikey{ukey: []byte("b"), seq: 1, kind: KindPut}, nil))
	if err := w.add(ikey{ukey: []byte("a"), seq: 2, kind: KindPut}, nil); err == nil {
		t.Fatal("out-of-order key accepted")
	}
}

// T8.3: flip every byte of a small table, one at a time. Every read gives
// the right answer or a checksum error, never wrong data.
func TestTableCorruptionIsDetected(t *testing.T) {
	clean := newFS(1)
	keys := seqKeys(40)
	val := func(i int) []byte { return []byte(fmt.Sprintf("value-%02d", i)) }
	writeTable(t, clean, "t.sst", keys, val, 128)
	f, _ := clean.Open("t.sst")
	size, _ := f.Size()
	orig := make([]byte, size)
	f.ReadAt(orig, 0)

	errorsSeen := 0
	for pos := 0; pos < len(orig); pos++ {
		fs := newFS(1)
		bad := bytes.Clone(orig)
		bad[pos] ^= 0x5a
		h, _ := fs.Create("t.sst")
		h.Write(bad)
		h.Close()
		tb, err := openTable(fs, "t.sst")
		if err != nil {
			errorsSeen++
			continue // detected when opening
		}
		for i, k := range keys {
			v, _, ok, err := tb.get(k.ukey)
			if err != nil {
				errorsSeen++
				continue
			}
			if ok && !bytes.Equal(v, val(i)) {
				t.Fatalf("byte %d flipped: get(%s) returned wrong data %q", pos, k.ukey, v)
			}
			// A flipped bloom bit may hide a key (a false negative) only if
			// the filter's checksum also failed, which reports an error.
			if !ok {
				t.Fatalf("byte %d flipped: get(%s) silently missed the key", pos, k.ukey)
			}
		}
	}
	if errorsSeen == 0 {
		t.Fatal("no corruption was ever reported")
	}
}

// T8.4: bad magic and truncated files give a clear error.
func TestTableBadFiles(t *testing.T) {
	fs := newFS(1)
	writeTable(t, fs, "t.sst", seqKeys(10), func(int) []byte { return []byte("v") }, 4096)
	f, _ := fs.Open("t.sst")
	size, _ := f.Size()
	b := make([]byte, size)
	f.ReadAt(b, 0)
	// A well-formed footer that claims version 2: the CRC is recomputed, so
	// only the version check can reject it.
	wrongVersion := bytes.Clone(b)
	ft := wrongVersion[size-footerSize:]
	binary.LittleEndian.PutUint32(ft[24:28], tableVersion+1)
	binary.LittleEndian.PutUint32(ft[28:32], crc32.Checksum(ft[:28], crcTable))
	for name, data := range map[string][]byte{
		"wrong version": wrongVersion,
		"truncated":     b[:size/2],
		"empty":         {},
		"bad magic":     append(bytes.Clone(b[:size-1]), b[size-1]^0xff),
	} {
		h, _ := fs.Create("bad.sst")
		h.Write(data)
		h.Close()
		if _, err := openTable(fs, "bad.sst"); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: err = %v, want ErrCorrupt", name, err)
		}
	}
}

// T8.5: 1,000,000 keys: no false negatives, false positive rate at most
// 1.2% (theory for 10 bits per key and 7 probes: 0.82%).
func TestBloomRates(t *testing.T) {
	n := 1_000_000
	if testing.Short() {
		n = 100_000
	}
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("present-%d", i))
	}
	f := newBloomFilter(keys, 10)
	for _, k := range keys {
		if !f.mayContain(k) {
			t.Fatalf("false negative for %s", k)
		}
	}
	fp := 0
	for i := 0; i < n; i++ {
		if f.mayContain([]byte(fmt.Sprintf("absent-%d", i))) {
			fp++
		}
	}
	rate := float64(fp) / float64(n)
	t.Logf("false positive rate %.3f%% over %d absent keys", 100*rate, n)
	if rate > 0.012 {
		t.Fatalf("false positive rate %.3f%%, want at most 1.2%%", 100*rate)
	}
}

// T8.6: fixed keys give fixed bit positions, so the hash is stable across
// restarts and Go versions. QUORUM_UPDATE_GOLDEN=1 rewrites the file.
func TestBloomGolden(t *testing.T) {
	keys := []string{"", "a", "quorum", "k000", "acct#1", strings.Repeat("z", 100)}
	var raw [][]byte
	for _, k := range keys {
		raw = append(raw, []byte(k))
	}
	f := newBloomFilter(raw, 10)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%q %v\n", k, f.bitPositions([]byte(k)))
	}
	const path = "testdata/bloom_golden.txt"
	if os.Getenv("QUORUM_UPDATE_GOLDEN") == "1" {
		must(t, os.MkdirAll("testdata", 0o755))
		must(t, os.WriteFile(path, []byte(b.String()), 0o644))
	}
	want, err := os.ReadFile(path)
	must(t, err)
	if b.String() != string(want) {
		t.Fatalf("bloom bit positions changed:\n%s\nwant:\n%s", b.String(), want)
	}
}
