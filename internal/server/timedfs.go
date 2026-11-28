package server

import (
	"time"

	"github.com/jsm05/quorum/internal/vfs"
)

// timedFS times every fsync (file and directory) into a histogram. delay,
// if set, is added to every fsync: a slow disk for benchmarks (M16).
type timedFS struct {
	vfs.FS
	h     *histogram
	delay time.Duration
}

type timedFile struct {
	vfs.File
	h     *histogram
	delay time.Duration
}

func (t *timedFS) wrap(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return &timedFile{File: f, h: t.h, delay: t.delay}, nil
}

func (t *timedFS) Create(name string) (vfs.File, error)     { return t.wrap(t.FS.Create(name)) }
func (t *timedFS) OpenAppend(name string) (vfs.File, error) { return t.wrap(t.FS.OpenAppend(name)) }

func (t *timedFS) SyncDir(dir string) error {
	start := time.Now()
	err := t.FS.SyncDir(dir)
	if t.delay > 0 {
		time.Sleep(t.delay)
	}
	t.h.observe(time.Since(start).Seconds())
	return err
}

func (f *timedFile) Sync() error {
	start := time.Now()
	err := f.File.Sync()
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	f.h.observe(time.Since(start).Seconds())
	return err
}
