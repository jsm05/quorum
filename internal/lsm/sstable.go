package lsm

import "github.com/jsm05/quorum/internal/vfs"

// ---- Bloom filter ----

type bloom struct {
	bits []byte
	k    uint8
}

func newBloomFilter(keys [][]byte, bitsPerKey int) bloom { panic("not implemented") }
func (b bloom) mayContain(key []byte) bool               { panic("not implemented") }
func (b bloom) bitPositions(key []byte) []uint32         { panic("not implemented") }

// ---- SSTable ----

type tableWriter struct{}

func newTableWriter(f vfs.File, bitsPerKey, blockSize int) *tableWriter { panic("not implemented") }
func (w *tableWriter) add(k ikey, value []byte) error                   { panic("not implemented") }
func (w *tableWriter) finish() (tableInfo, error)                       { panic("not implemented") }

type tableInfo struct {
	Size              int64
	Smallest, Largest []byte
	Count             int
}

type table struct{}

func openTable(fs vfs.FS, name string) (*table, error)       { panic("not implemented") }
func (t *table) get(ukey []byte) ([]byte, Kind, bool, error) { panic("not implemented") }
func (t *table) iter() internalIter                          { panic("not implemented") }
func (t *table) err() error                                  { panic("not implemented") }
