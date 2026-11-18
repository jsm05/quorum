package lsm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
)

// Kind says whether a version is a value or a tombstone.
type Kind uint8

const (
	KindDelete Kind = 0
	KindPut    Kind = 1
)

// ErrClosed is returned after Close.
var ErrClosed = errors.New("lsm: closed")

// ErrCorrupt means stored data failed a check that a torn write cannot
// explain.
var ErrCorrupt = errors.New("lsm: corrupt data")

// ---- Batches ----

// Batch is a group of writes applied atomically: after a crash either all
// of them are there or none (they share one WAL record).
type Batch struct {
	ops []batchOp
}

type batchOp struct {
	kind       Kind
	key, value []byte
}

// Put adds or replaces key. The batch keeps its own copies.
func (b *Batch) Put(key, value []byte) {
	b.ops = append(b.ops, batchOp{kind: KindPut, key: bytes.Clone(key), value: bytes.Clone(value)})
}

// Delete removes key.
func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, batchOp{kind: KindDelete, key: bytes.Clone(key)})
}

// Len returns the number of writes in the batch.
func (b *Batch) Len() int { return len(b.ops) }

// encodeBatch: | first seq u64 | count u32 | per op: kind u8, key len uvarint,
// key, and for puts value len uvarint, value |.
func encodeBatch(seq uint64, b *Batch) []byte {
	buf := make([]byte, 12, 12+16*len(b.ops))
	binary.LittleEndian.PutUint64(buf[0:8], seq)
	binary.LittleEndian.PutUint32(buf[8:12], uint32(len(b.ops)))
	for _, op := range b.ops {
		buf = append(buf, byte(op.kind))
		buf = binary.AppendUvarint(buf, uint64(len(op.key)))
		buf = append(buf, op.key...)
		if op.kind == KindPut {
			buf = binary.AppendUvarint(buf, uint64(len(op.value)))
			buf = append(buf, op.value...)
		}
	}
	return buf
}

func decodeBatch(data []byte) (uint64, []batchOp, error) {
	if len(data) < 12 {
		return 0, nil, fmt.Errorf("%w: batch of %d bytes", ErrCorrupt, len(data))
	}
	seq := binary.LittleEndian.Uint64(data[0:8])
	n := binary.LittleEndian.Uint32(data[8:12])
	rest := data[12:]
	readBytes := func() ([]byte, bool) {
		l, k := binary.Uvarint(rest)
		if k <= 0 || l > uint64(len(rest)-k) {
			return nil, false
		}
		v := bytes.Clone(rest[k : k+int(l)])
		rest = rest[k+int(l):]
		return v, true
	}
	ops := make([]batchOp, 0, min(n, 1024))
	for i := uint32(0); i < n; i++ {
		if len(rest) == 0 {
			return 0, nil, fmt.Errorf("%w: batch ends after %d of %d ops", ErrCorrupt, i, n)
		}
		op := batchOp{kind: Kind(rest[0])}
		rest = rest[1:]
		if op.kind != KindPut && op.kind != KindDelete {
			return 0, nil, fmt.Errorf("%w: op kind %d", ErrCorrupt, op.kind)
		}
		var ok bool
		if op.key, ok = readBytes(); !ok {
			return 0, nil, fmt.Errorf("%w: bad key in op %d", ErrCorrupt, i)
		}
		if op.kind == KindPut {
			if op.value, ok = readBytes(); !ok {
				return 0, nil, fmt.Errorf("%w: bad value in op %d", ErrCorrupt, i)
			}
		}
		ops = append(ops, op)
	}
	if len(rest) != 0 {
		return 0, nil, fmt.Errorf("%w: %d trailing bytes after batch", ErrCorrupt, len(rest))
	}
	return seq, ops, nil
}

// ---- Internal keys ----

// ikey is a user key with the sequence number and kind of one version.
type ikey struct {
	ukey []byte
	seq  uint64
	kind Kind
}

// compareIkey orders by user key ascending, then sequence descending, so
// the newest version of a key comes first.
func compareIkey(a, b ikey) int {
	if c := bytes.Compare(a.ukey, b.ukey); c != 0 {
		return c
	}
	switch {
	case a.seq > b.seq:
		return -1
	case a.seq < b.seq:
		return 1
	}
	return 0
}

// ---- Skip list (the memtable) ----

const maxHeight = 12

type slNode struct {
	key   ikey
	value []byte
	next  [maxHeight]*slNode
}

// skiplist is a sorted linked list with express lanes: each node is on
// level 0 and, with probability 1/4 per level, on higher levels too, so a
// search skips most nodes. Insert and search are O(log n) on average. Unlike
// a sorted slice, inserting does not move anything; unlike a hash map, it
// iterates in order, which is what flushing to a sorted file needs.
type skiplist struct {
	head   slNode
	height int
	rng    *rand.Rand // seeded: node heights only affect speed, but runs must replay
	bytes  int        // approximate memory used, to decide when to flush
	count  int
}

func newSkiplist(seed uint64) *skiplist {
	return &skiplist{height: 1, rng: rand.New(rand.NewPCG(seed, 0x5eed))}
}

func (s *skiplist) randomHeight() int {
	h := 1
	for h < maxHeight && s.rng.IntN(4) == 0 {
		h++
	}
	return h
}

// findGE fills prev with, on each level, the last node before k, and
// returns the first node at or after k on level 0.
func (s *skiplist) findGE(k ikey, prev *[maxHeight]*slNode) *slNode {
	x := &s.head
	for lvl := s.height - 1; lvl >= 0; lvl-- {
		for x.next[lvl] != nil && compareIkey(x.next[lvl].key, k) < 0 {
			x = x.next[lvl]
		}
		if prev != nil {
			prev[lvl] = x
		}
	}
	return x.next[0]
}

func (s *skiplist) insert(k ikey, value []byte) {
	var prev [maxHeight]*slNode
	s.findGE(k, &prev)
	h := s.randomHeight()
	for lvl := s.height; lvl < h; lvl++ {
		prev[lvl] = &s.head
	}
	s.height = max(s.height, h)
	n := &slNode{key: k, value: value}
	for lvl := 0; lvl < h; lvl++ {
		n.next[lvl] = prev[lvl].next[lvl]
		prev[lvl].next[lvl] = n
	}
	s.bytes += len(k.ukey) + len(value) + 32
	s.count++
}

func (s *skiplist) iter() *slIter { return &slIter{s: s, n: s.head.next[0]} }

// slIter walks every version in the skip list in internal-key order.
type slIter struct {
	s *skiplist
	n *slNode
}

func (it *slIter) valid() bool   { return it.n != nil }
func (it *slIter) key() ikey     { return it.n.key }
func (it *slIter) value() []byte { return it.n.value }
func (it *slIter) next()         { it.n = it.n.next[0] }
func (it *slIter) err() error    { return nil }

// seekGE moves to the newest version of the first user key >= ukey.
func (it *slIter) seekGE(ukey []byte) {
	it.n = it.s.findGE(ikey{ukey: ukey, seq: math.MaxUint64}, nil)
}
