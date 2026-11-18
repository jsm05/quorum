package lsm

import (
	"github.com/jsm05/quorum/internal/vfs"
	"github.com/jsm05/quorum/internal/wal"
)

// Kind says whether a version is a value or a tombstone.
type Kind uint8

const (
	KindDelete Kind = 0
	KindPut    Kind = 1
)

// Batch is a group of writes applied atomically: after a crash either all
// of them are there or none.
type Batch struct {
	ops []batchOp
}

type batchOp struct {
	kind       Kind
	key, value []byte
}

func (b *Batch) Put(key, value []byte) { panic("not implemented") }
func (b *Batch) Delete(key []byte)     { panic("not implemented") }
func (b *Batch) Len() int              { return len(b.ops) }

func encodeBatch(seq uint64, b *Batch) []byte            { panic("not implemented") }
func decodeBatch(data []byte) (uint64, []batchOp, error) { panic("not implemented") }

// Options tunes the engine. Zero values mean the defaults.
type Options struct {
	MemtableSize int  // flush the memtable past this many bytes [4 MiB] (M8)
	NoSync       bool // do not fsync the WAL on every batch
	WAL          wal.Options
}

// DB is an open engine.
type DB struct{}

func Open(fs vfs.FS, dir string, opts Options) (*DB, error) { panic("not implemented") }
func (db *DB) Apply(b *Batch) error                         { panic("not implemented") }
func (db *DB) Get(key []byte) ([]byte, bool, error)         { panic("not implemented") }
func (db *DB) NewIterator() *Iterator                       { panic("not implemented") }
func (db *DB) LastSeq() uint64                              { panic("not implemented") }
func (db *DB) Close() error                                 { panic("not implemented") }

// Iterator walks live keys in order.
type Iterator struct{}

func (it *Iterator) Valid() bool       { panic("not implemented") }
func (it *Iterator) Key() []byte       { panic("not implemented") }
func (it *Iterator) Value() []byte     { panic("not implemented") }
func (it *Iterator) Next()             { panic("not implemented") }
func (it *Iterator) SeekGE(key []byte) { panic("not implemented") }

// internal key and skip list
type ikey struct {
	ukey []byte
	seq  uint64
	kind Kind
}

type skiplist struct{}

func newSkiplist(seed uint64) *skiplist         { panic("not implemented") }
func (s *skiplist) insert(k ikey, value []byte) { panic("not implemented") }
func (s *skiplist) iter() *slIter               { panic("not implemented") }

type slIter struct{}

func (it *slIter) valid() bool        { panic("not implemented") }
func (it *slIter) key() ikey          { panic("not implemented") }
func (it *slIter) value() []byte      { panic("not implemented") }
func (it *slIter) next()              { panic("not implemented") }
func (it *slIter) seekGE(ukey []byte) { panic("not implemented") }

// ErrClosed is returned after Close.
var ErrClosed = errorString("lsm: closed")

type errorString string

func (e errorString) Error() string { return string(e) }
