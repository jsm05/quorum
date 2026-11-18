package kv

import (
	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/vfs"
)

type LsmSM struct{ core }

func OpenLsmSM(fs vfs.FS, dir string, maxSessions int, opts lsm.Options) (*LsmSM, error) {
	panic("not implemented")
}
func (s *LsmSM) Apply(index, term uint64, data []byte) Result { panic("not implemented") }
func (s *LsmSM) AppliedTerm() uint64                          { panic("not implemented") }
func (s *LsmSM) Hash() uint64                                 { panic("not implemented") }
func (s *LsmSM) Snapshot() ([]byte, error)                    { panic("not implemented") }
func (s *LsmSM) Checkpoint() error                            { panic("not implemented") }
func (s *LsmSM) Restore(term uint64, data []byte) error       { panic("not implemented") }
func (s *LsmSM) Err() error                                   { panic("not implemented") }
func (s *LsmSM) Close() error                                 { panic("not implemented") }

type SnapshotSource struct{}

func (s *LsmSM) OpenSnapshot() *SnapshotSource     { panic("not implemented") }
func (src *SnapshotSource) Bytes() ([]byte, error) { panic("not implemented") }
func (src *SnapshotSource) Close()                 { panic("not implemented") }
