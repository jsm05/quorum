package lsm

import (
	"bytes"
	"fmt"
	"path"

	"github.com/jsm05/quorum/internal/vfs"
	"github.com/jsm05/quorum/internal/wal"
)

// Options tunes the engine. Zero values mean the defaults.
type Options struct {
	MemtableSize int  // flush the memtable past this many bytes [4 MiB] (M8)
	NoSync       bool // do not fsync the WAL on every batch
	WAL          wal.Options
}

// DB is an open engine. It is not safe for use from several goroutines.
type DB struct {
	fs     vfs.FS
	dir    string
	opts   Options
	wal    *wal.WAL
	mem    *skiplist
	seq    uint64 // last sequence number used
	closed bool
	tables []*tableFile // L0, oldest first
}

// tableFile is one live table.
type tableFile struct {
	num  uint64
	info tableInfo
	t    *table
}

// Flush writes the memtable to a new L0 table.
func (db *DB) Flush() error { panic("not implemented") }

// Open opens (or creates) the engine in dir and recovers it from its WAL.
func Open(fs vfs.FS, dir string, opts Options) (*DB, error) {
	if opts.MemtableSize <= 0 {
		opts.MemtableSize = 4 << 20
	}
	db := &DB{fs: fs, dir: dir, opts: opts, mem: newSkiplist(1)}
	w, rp, err := wal.Open(fs, path.Join(dir, "wal"), opts.WAL)
	if err != nil {
		return nil, fmt.Errorf("lsm: open wal: %w", err)
	}
	db.wal = w
	for _, r := range rp.Records {
		seq, ops, err := decodeBatch(r.Data)
		if err != nil {
			return nil, err // the checksum passed, so this is not a torn write
		}
		db.insert(seq, ops)
	}
	return db, nil
}

// insert puts a batch's versions into the memtable, numbered from seq.
func (db *DB) insert(seq uint64, ops []batchOp) {
	for i, op := range ops {
		db.mem.insert(ikey{ukey: op.key, seq: seq + uint64(i), kind: op.kind}, op.value)
	}
	if last := seq + uint64(len(ops)) - 1; len(ops) > 0 && last > db.seq {
		db.seq = last
	}
}

// Apply writes a batch atomically: one WAL record, fsynced unless NoSync,
// then the memtable. If it returns an error the batch may or may not be
// durable, and the DB must not be used any more.
func (db *DB) Apply(b *Batch) error {
	if db.closed {
		return ErrClosed
	}
	if len(b.ops) == 0 {
		return nil
	}
	seq := db.seq + 1
	if _, err := db.wal.Append(wal.Record{Type: wal.TypeEntry, Data: encodeBatch(seq, b)}); err != nil {
		return err
	}
	if !db.opts.NoSync {
		if err := db.wal.Sync(); err != nil {
			return err
		}
	}
	db.insert(seq, b.ops)
	return nil
}

// Get returns the newest value of key, or false if it does not exist.
func (db *DB) Get(key []byte) ([]byte, bool, error) {
	if db.closed {
		return nil, false, ErrClosed
	}
	it := db.mem.iter()
	it.seekGE(key)
	if it.valid() && bytes.Equal(it.key().ukey, key) {
		if it.key().kind == KindPut {
			return bytes.Clone(it.value()), true, nil
		}
		return nil, false, nil // newest version is a tombstone
	}
	return nil, false, nil
}

// LastSeq returns the last sequence number used.
func (db *DB) LastSeq() uint64 { return db.seq }

// Close closes the WAL.
func (db *DB) Close() error {
	if db.closed {
		return ErrClosed
	}
	db.closed = true
	return db.wal.Close()
}

// NewIterator returns an iterator over live keys, positioned at the first.
func (db *DB) NewIterator() *Iterator {
	it := &Iterator{src: db.mem.iter()}
	it.settle()
	return it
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

// Iterator walks live keys in order: for each user key it shows the newest
// version, and hides keys whose newest version is a tombstone.
type Iterator struct {
	src internalIter
}

// settle moves past tombstoned keys until the source sits on the newest
// version of a live key.
func (it *Iterator) settle() {
	for it.src.valid() && it.src.key().kind == KindDelete {
		it.skipKey(it.src.key().ukey)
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
