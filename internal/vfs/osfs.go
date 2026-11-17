package vfs

import (
	"fmt"
	"os"
	"path/filepath"
)

// OSFS is the real filesystem, rooted at a directory.
type OSFS struct {
	root string
}

// NewOSFS returns an FS whose paths are relative to root.
func NewOSFS(root string) *OSFS { return &OSFS{root: root} }

func (o *OSFS) path(name string) string {
	return filepath.Join(o.root, filepath.FromSlash(name))
}

func (o *OSFS) Create(name string) (File, error) {
	f, err := os.OpenFile(o.path(name), os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &osFile{f: f}, nil
}

func (o *OSFS) OpenAppend(name string) (File, error) {
	f, err := os.OpenFile(o.path(name), os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		return nil, err
	}
	return &osFile{f: f}, nil
}

func (o *OSFS) Open(name string) (File, error) {
	f, err := os.Open(o.path(name))
	if err != nil {
		return nil, err
	}
	return &osFile{f: f, readOnly: true}, nil
}

func (o *OSFS) Remove(name string) error { return os.Remove(o.path(name)) }

func (o *OSFS) Rename(oldname, newname string) error {
	return os.Rename(o.path(oldname), o.path(newname))
}

func (o *OSFS) List(dir string) ([]string, error) {
	entries, err := os.ReadDir(o.path(dir))
	if err != nil {
		return nil, err
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name() // os.ReadDir already sorts by name
	}
	return names, nil
}

func (o *OSFS) MkdirAll(dir string) error { return os.MkdirAll(o.path(dir), 0o755) }

// SyncDir fsyncs the directory itself, which is what makes a create, rename
// or remove inside it survive a power cut on Linux.
func (o *OSFS) SyncDir(dir string) error {
	d, err := os.Open(o.path(dir))
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		d.Close()
		return fmt.Errorf("sync dir %s: %w", dir, err)
	}
	return d.Close()
}

type osFile struct {
	f        *os.File
	readOnly bool
}

func (f *osFile) Write(p []byte) (int, error) {
	if f.readOnly {
		return 0, ErrReadOnly
	}
	return f.f.Write(p)
}

func (f *osFile) ReadAt(p []byte, off int64) (int, error) { return f.f.ReadAt(p, off) }
func (f *osFile) Sync() error                             { return f.f.Sync() }
func (f *osFile) Truncate(size int64) error               { return f.f.Truncate(size) }
func (f *osFile) Close() error                            { return f.f.Close() }

func (f *osFile) Size() (int64, error) {
	st, err := f.f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}
