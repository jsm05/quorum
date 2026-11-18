package lsm

import "errors"

const numLevels = 7

// ErrWriteStall is returned by Apply when L0 is too deep and maintenance
// is manual.
var ErrWriteStall = errors.New("lsm: write stall: too many L0 tables, run MaintenanceStep")

type Snapshot struct{}

func (db *DB) NewSnapshot() *Snapshot                    { panic("not implemented") }
func (s *Snapshot) Get(key []byte) ([]byte, bool, error) { panic("not implemented") }
func (s *Snapshot) NewIterator() *Iterator               { panic("not implemented") }
func (s *Snapshot) Release()                             { panic("not implemented") }

func newUserIter(src internalIter, readSeq uint64, release func()) *Iterator {
	panic("not implemented")
}
func (it *Iterator) Close() { panic("not implemented") }

func (db *DB) MaintenanceStep() (bool, error) { panic("not implemented") }
func (db *DB) CompactAll() error              { panic("not implemented") }
func (db *DB) compactLevel(level int) error   { panic("not implemented") }
func (db *DB) checkLevels() error             { panic("not implemented") }

type Metrics struct {
	UserBytes, WALBytes, FlushBytes, CompactionBytes int64
	Flushes, Compactions                             int
	FilesPerLevel                                    [numLevels]int
	TablesProbed, BloomSkips                         int64
	LastReadTables                                   int
}

func (db *DB) Metrics() Metrics     { panic("not implemented") }
func (m Metrics) WriteAmp() float64 { panic("not implemented") }
