package server

import (
	"time"

	"github.com/jsm05/quorum/internal/vfs"
)

// timedFS times every fsync (file and directory) into a histogram.
type timedFS struct {
	vfs.FS
	h *histogram
}

type timedFile struct {
	vfs.File
	h *histogram
}

func (t *timedFS) wrap(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return &timedFile{File: f, h: t.h}, nil
}

func (t *timedFS) Create(name string) (vfs.File, error)     { return t.wrap(t.FS.Create(name)) }
func (t *timedFS) OpenAppend(name string) (vfs.File, error) { return t.wrap(t.FS.OpenAppend(name)) }

func (t *timedFS) SyncDir(dir string) error {
	start := time.Now()
	err := t.FS.SyncDir(dir)
	t.h.observe(time.Since(start).Seconds())
	return err
}

func (f *timedFile) Sync() error {
	start := time.Now()
	err := f.File.Sync()
	f.h.observe(time.Since(start).Seconds())
	return err
}
