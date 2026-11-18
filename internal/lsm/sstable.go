package lsm

import (
	"bytes"
	"encoding/binary"

	"fmt"
	"hash/crc32"
	"math"
	"sort"

	"github.com/jsm05/quorum/internal/vfs"
)

// SSTable file layout (DESIGN 8.4). Every block is followed by its CRC32C.
//
//	data block 0 | crc
//	...
//	data block n | crc
//	filter block | crc     bloom filter bits, then the probe count
//	index block  | crc     per data block: last key, offset, length
//	footer (40 bytes)      filter off u64, filter len u32, index off u64,
//	                       index len u32, version u32, crc u32, magic u64
//
// Entries in data and index blocks:
//
//	key len uvarint | user key | seq uvarint | kind u8 | value len uvarint | value
//
// (index entries carry offset and length uvarints in place of the value).
// No prefix compression in v1: simpler, and the bloom filter matters more.

const (
	tableMagic    = 0x6d75726f75712e31 // "1.quorum" read little-endian
	tableVersion  = 1
	footerSize    = 40
	crcSize       = 4
	defaultBlock  = 4096
	defaultBloomK = 10 // bits per key
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ---- Bloom filter ----

// bloom answers "is this key maybe in the table?". It can say yes for an
// absent key (a false positive) but never no for a present one, so a no
// lets a read skip the table without touching its data blocks.
type bloom struct {
	bits []byte
	k    uint8 // probes per key
}

// bloomHash is FNV-1a 64 over the key. Its two halves drive double hashing:
// probe i sets bit (h1 + i*h2) mod m, which behaves like k independent
// hashes for a fraction of the cost (Kirsch and Mitzenmacher, 2006).
func bloomHash(key []byte) (h1, h2 uint64) {
	h := uint64(14695981039346656037)
	for _, c := range key {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h, h>>32 | 1 // h2 odd, so the probes never collapse onto one bit
}

func newBloomFilter(keys [][]byte, bitsPerKey int) bloom {
	k := uint8(math.Round(float64(bitsPerKey) * math.Ln2)) // 10 bits -> 7 probes
	k = max(1, min(k, 30))
	nbits := max(64, len(keys)*bitsPerKey)
	b := bloom{bits: make([]byte, (nbits+7)/8), k: k}
	for _, key := range keys {
		for _, p := range b.bitPositions(key) {
			b.bits[p/8] |= 1 << (p % 8)
		}
	}
	return b
}

// bitPositions returns the k bits key maps to.
func (b bloom) bitPositions(key []byte) []uint32 {
	m := uint64(len(b.bits)) * 8
	h1, h2 := bloomHash(key)
	out := make([]uint32, b.k)
	for i := range out {
		out[i] = uint32((h1 + uint64(i)*h2) % m)
	}
	return out
}

func (b bloom) mayContain(key []byte) bool {
	if len(b.bits) == 0 {
		return true
	}
	m := uint64(len(b.bits)) * 8
	h1, h2 := bloomHash(key)
	for i := uint64(0); i < uint64(b.k); i++ {
		p := (h1 + i*h2) % m
		if b.bits[p/8]&(1<<(p%8)) == 0 {
			return false
		}
	}
	return true
}

func (b bloom) encode() []byte { return append(bytes.Clone(b.bits), b.k) }

// ---- Writer ----

type blockHandle struct {
	last   ikey
	offset uint64
	length uint64 // without the CRC
}

// tableWriter streams sorted entries into a table file.
type tableWriter struct {
	f          vfs.File
	bitsPerKey int
	blockSize  int

	off      uint64
	block    []byte
	index    []blockHandle
	keys     [][]byte // distinct user keys, for the bloom filter
	prev     ikey
	count    int
	smallest []byte
}

func newTableWriter(f vfs.File, bitsPerKey, blockSize int) *tableWriter {
	if blockSize <= 0 {
		blockSize = defaultBlock
	}
	return &tableWriter{f: f, bitsPerKey: bitsPerKey, blockSize: blockSize}
}

func appendIkey(buf []byte, k ikey) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(k.ukey)))
	buf = append(buf, k.ukey...)
	buf = binary.AppendUvarint(buf, k.seq)
	return append(buf, byte(k.kind))
}

// add appends one entry. Entries must arrive in strictly increasing
// internal-key order.
func (w *tableWriter) add(k ikey, value []byte) error {
	if w.count > 0 && compareIkey(w.prev, k) >= 0 {
		return fmt.Errorf("lsm: table keys out of order: %q/%d after %q/%d", k.ukey, k.seq, w.prev.ukey, w.prev.seq)
	}
	k = ikey{ukey: bytes.Clone(k.ukey), seq: k.seq, kind: k.kind}
	if w.count == 0 {
		w.smallest = k.ukey
	}
	if w.count == 0 || !bytes.Equal(w.prev.ukey, k.ukey) {
		w.keys = append(w.keys, k.ukey)
	}
	w.block = appendIkey(w.block, k)
	w.block = binary.AppendUvarint(w.block, uint64(len(value)))
	w.block = append(w.block, value...)
	w.prev = k
	w.count++
	if len(w.block) >= w.blockSize {
		return w.flushBlock()
	}
	return nil
}

// writeBlock writes data and its CRC, and returns where data starts.
// estimatedSize is the file size if the table were finished now, minus
// the filter, index and footer.
func (w *tableWriter) estimatedSize() int64 { return int64(w.off) + int64(len(w.block)) }

func (w *tableWriter) writeBlock(data []byte) (uint64, error) {
	off := w.off
	buf := binary.LittleEndian.AppendUint32(bytes.Clone(data), crc32.Checksum(data, crcTable))
	if _, err := w.f.Write(buf); err != nil {
		return 0, err
	}
	w.off += uint64(len(buf))
	return off, nil
}

func (w *tableWriter) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	off, err := w.writeBlock(w.block)
	if err != nil {
		return err
	}
	w.index = append(w.index, blockHandle{last: w.prev, offset: off, length: uint64(len(w.block))})
	w.block = w.block[:0]
	return nil
}

type tableInfo struct {
	Size              int64
	Smallest, Largest []byte
	Count             int
}

// finish writes the filter, index and footer. The caller syncs the file.
func (w *tableWriter) finish() (tableInfo, error) {
	if err := w.flushBlock(); err != nil {
		return tableInfo{}, err
	}
	filter := newBloomFilter(w.keys, w.bitsPerKey).encode()
	filterOff, err := w.writeBlock(filter)
	if err != nil {
		return tableInfo{}, err
	}
	var index []byte
	for _, h := range w.index {
		index = appendIkey(index, h.last)
		index = binary.AppendUvarint(index, h.offset)
		index = binary.AppendUvarint(index, h.length)
	}
	indexOff, err := w.writeBlock(index)
	if err != nil {
		return tableInfo{}, err
	}
	ft := make([]byte, 0, footerSize)
	ft = binary.LittleEndian.AppendUint64(ft, filterOff)
	ft = binary.LittleEndian.AppendUint32(ft, uint32(len(filter)))
	ft = binary.LittleEndian.AppendUint64(ft, indexOff)
	ft = binary.LittleEndian.AppendUint32(ft, uint32(len(index)))
	ft = binary.LittleEndian.AppendUint32(ft, tableVersion)
	ft = binary.LittleEndian.AppendUint32(ft, crc32.Checksum(ft, crcTable))
	ft = binary.LittleEndian.AppendUint64(ft, tableMagic)
	if _, err := w.f.Write(ft); err != nil {
		return tableInfo{}, err
	}
	w.off += footerSize
	return tableInfo{Size: int64(w.off), Smallest: w.smallest, Largest: w.prev.ukey, Count: w.count}, nil
}

// ---- Reader ----

// table is an open SSTable. The index and bloom filter stay in memory;
// data blocks are read and checked on demand.
type table struct {
	f      vfs.File
	name   string
	size   int64
	filter bloom
	index  []blockHandle
	limit  uint64 // data blocks end here (the filter block starts)
}

func corrupt(name, format string, args ...any) error {
	return fmt.Errorf("%w: %s: %s", ErrCorrupt, name, fmt.Sprintf(format, args...))
}

func openTable(fs vfs.FS, name string) (*table, error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	t, err := loadTable(f, name)
	if err != nil {
		f.Close()
		return nil, err
	}
	return t, nil
}

func loadTable(f vfs.File, name string) (*table, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	if size < footerSize {
		return nil, corrupt(name, "%d bytes is too small for a table", size)
	}
	ft := make([]byte, footerSize)
	if _, err := f.ReadAt(ft, size-footerSize); err != nil {
		return nil, err
	}
	if binary.LittleEndian.Uint64(ft[32:40]) != tableMagic {
		return nil, corrupt(name, "bad magic (not a table, or truncated)")
	}
	if crc32.Checksum(ft[:28], crcTable) != binary.LittleEndian.Uint32(ft[28:32]) {
		return nil, corrupt(name, "footer checksum mismatch")
	}
	if v := binary.LittleEndian.Uint32(ft[24:28]); v != tableVersion {
		return nil, corrupt(name, "table version %d, this build reads %d", v, tableVersion)
	}
	t := &table{f: f, name: name, size: size}
	filterOff := binary.LittleEndian.Uint64(ft[0:8])
	filterLen := uint64(binary.LittleEndian.Uint32(ft[8:12]))
	indexOff := binary.LittleEndian.Uint64(ft[12:20])
	indexLen := uint64(binary.LittleEndian.Uint32(ft[20:24]))
	if filterOff+filterLen+crcSize != indexOff || indexOff+indexLen+crcSize != uint64(size-footerSize) {
		return nil, corrupt(name, "footer offsets do not fit the file")
	}
	t.limit = filterOff

	fb, err := t.readBlock(filterOff, filterLen)
	if err != nil {
		return nil, err
	}
	if len(fb) == 0 {
		return nil, corrupt(name, "empty filter block")
	}
	t.filter = bloom{bits: fb[:len(fb)-1], k: fb[len(fb)-1]}

	ib, err := t.readBlock(indexOff, indexLen)
	if err != nil {
		return nil, err
	}
	var next uint64 // data blocks must tile the start of the file
	for len(ib) > 0 {
		var h blockHandle
		var ok bool
		if h.last, ib, ok = readIkey(ib); !ok {
			return nil, corrupt(name, "bad index entry")
		}
		var n1, n2 int
		h.offset, n1 = binary.Uvarint(ib)
		if n1 > 0 {
			h.length, n2 = binary.Uvarint(ib[n1:])
		}
		if n1 <= 0 || n2 <= 0 || h.offset != next || h.offset+h.length+crcSize > t.limit {
			return nil, corrupt(name, "bad index entry")
		}
		ib = ib[n1+n2:]
		next = h.offset + h.length + crcSize
		t.index = append(t.index, h)
	}
	if next != t.limit {
		return nil, corrupt(name, "index does not cover the data blocks")
	}
	return t, nil
}

// readBlock reads one block and checks its CRC.
func (t *table) readBlock(off, length uint64) ([]byte, error) {
	buf := make([]byte, length+crcSize)
	if _, err := t.f.ReadAt(buf, int64(off)); err != nil {
		return nil, fmt.Errorf("lsm: %s: read block at %d: %w", t.name, off, err)
	}
	data := buf[:length]
	if crc32.Checksum(data, crcTable) != binary.LittleEndian.Uint32(buf[length:]) {
		return nil, corrupt(t.name, "block at offset %d: checksum mismatch", off)
	}
	return data, nil
}

func readIkey(b []byte) (ikey, []byte, bool) {
	l, n := binary.Uvarint(b)
	if n <= 0 || l > uint64(len(b)-n) {
		return ikey{}, nil, false
	}
	k := ikey{ukey: b[n : n+int(l)]}
	b = b[n+int(l):]
	seq, n := binary.Uvarint(b)
	if n <= 0 || len(b) < n+1 {
		return ikey{}, nil, false
	}
	k.seq, k.kind = seq, Kind(b[n])
	if k.kind != KindPut && k.kind != KindDelete {
		return ikey{}, nil, false
	}
	return k, b[n+1:], true
}

type entry struct {
	key   ikey
	value []byte
}

// loadBlock reads data block i and decodes all its entries.
func (t *table) loadBlock(i int) ([]entry, error) {
	h := t.index[i]
	data, err := t.readBlock(h.offset, h.length)
	if err != nil {
		return nil, err
	}
	var out []entry
	for len(data) > 0 {
		k, rest, ok := readIkey(data)
		if !ok {
			return nil, corrupt(t.name, "bad entry in block %d", i)
		}
		l, n := binary.Uvarint(rest)
		if n <= 0 || l > uint64(len(rest)-n) {
			return nil, corrupt(t.name, "bad value in block %d", i)
		}
		out = append(out, entry{key: k, value: rest[n : n+int(l)]})
		data = rest[n+int(l):]
	}
	if len(out) == 0 || compareIkey(out[len(out)-1].key, h.last) != 0 {
		return nil, corrupt(t.name, "block %d does not end at its index key", i)
	}
	return out, nil
}

// findBlock returns the first block whose last key is >= target, or
// len(index).
func (t *table) findBlock(target ikey) int {
	return sort.Search(len(t.index), func(i int) bool { return compareIkey(t.index[i].last, target) >= 0 })
}

// get returns the newest version of ukey in this table: its value and
// kind, and whether there is one.
func (t *table) get(ukey []byte) ([]byte, Kind, bool, error) {
	if !t.filter.mayContain(ukey) {
		return nil, 0, false, nil
	}
	return t.lookup(ukey, math.MaxUint64)
}

// lookup returns the newest version of ukey with a sequence number at or
// below readSeq, without consulting the bloom filter.
func (t *table) lookup(ukey []byte, readSeq uint64) ([]byte, Kind, bool, error) {
	target := ikey{ukey: ukey, seq: readSeq}
	b := t.findBlock(target)
	if b == len(t.index) {
		return nil, 0, false, nil
	}
	entries, err := t.loadBlock(b)
	if err != nil {
		return nil, 0, false, err
	}
	i := sort.Search(len(entries), func(i int) bool { return compareIkey(entries[i].key, target) >= 0 })
	if i == len(entries) || !bytes.Equal(entries[i].key.ukey, ukey) {
		return nil, 0, false, nil
	}
	return bytes.Clone(entries[i].value), entries[i].key.kind, true, nil
}

func (t *table) close() error { return t.f.Close() }

func (t *table) iter() internalIter {
	it := &tableIter{t: t, block: -1}
	it.loadFrom(0, 0)
	return it
}

// tableIter walks a table's entries in order, one decoded block at a time.
type tableIter struct {
	t       *table
	block   int
	entries []entry
	pos     int
	e       error
}

// loadFrom positions the iterator at entry pos of block b, moving on to
// later blocks if needed.
func (it *tableIter) loadFrom(b, pos int) {
	for ; b < len(it.t.index); b, pos = b+1, 0 {
		entries, err := it.t.loadBlock(b)
		if err != nil {
			it.e, it.block, it.entries = err, len(it.t.index), nil
			return
		}
		if pos < len(entries) {
			it.block, it.entries, it.pos = b, entries, pos
			return
		}
	}
	it.block, it.entries = len(it.t.index), nil
}

func (it *tableIter) valid() bool   { return it.entries != nil && it.pos < len(it.entries) }
func (it *tableIter) key() ikey     { return it.entries[it.pos].key }
func (it *tableIter) value() []byte { return it.entries[it.pos].value }
func (it *tableIter) err() error    { return it.e }

func (it *tableIter) next() {
	it.pos++
	if it.pos >= len(it.entries) {
		it.loadFrom(it.block+1, 0)
	}
}

func (it *tableIter) seekGE(ukey []byte) {
	b := it.t.findBlock(ikey{ukey: ukey, seq: math.MaxUint64})
	if b == len(it.t.index) {
		it.block, it.entries = b, nil
		return
	}
	it.loadFrom(b, 0)
	if !it.valid() {
		return
	}
	target := ikey{ukey: ukey, seq: math.MaxUint64}
	it.pos = sort.Search(len(it.entries), func(i int) bool { return compareIkey(it.entries[i].key, target) >= 0 })
	if it.pos >= len(it.entries) {
		it.loadFrom(it.block+1, 0)
	}
}
