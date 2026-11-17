package vfs

import "errors"

// File is an open file. Writes always append at the end.
type File interface {
	// Write appends p to the end of the file.
	Write(p []byte) (int, error)
	// ReadAt reads len(p) bytes from offset off. Like io.ReaderAt, it
	// returns io.EOF if fewer bytes were available.
	ReadAt(p []byte, off int64) (int, error)
	// Sync makes everything written so far durable.
	Sync() error
	// Truncate cuts the file to size bytes. Later writes append from there.
	Truncate(size int64) error
	// Size returns the current length of the file.
	Size() (int64, error)
	Close() error
}

// FS is a filesystem.
type FS interface {
	// Create makes an empty file, replacing any existing file of that name,
	// and opens it for reading and appending.
	Create(name string) (File, error)
	// OpenAppend opens an existing file for reading and appending.
	OpenAppend(name string) (File, error)
	// Open opens an existing file read-only.
	Open(name string) (File, error)
	// Remove deletes a file.
	Remove(name string) error
	// Rename moves oldname to newname, replacing newname if it exists.
	Rename(oldname, newname string) error
	// List returns the names (not paths) of the entries in dir, sorted.
	List(dir string) ([]string, error)
	// MkdirAll creates dir and any missing parents.
	MkdirAll(dir string) error
	// SyncDir makes the creates, renames and removes inside dir durable.
	SyncDir(dir string) error
}

// ErrCrashed is returned by CrashFS for every operation between a crash and
// the next Restart, and by any file handle opened before the crash.
var ErrCrashed = errors.New("vfs: filesystem crashed")

// ErrReadOnly is returned when writing to a file opened with Open.
var ErrReadOnly = errors.New("vfs: file opened read-only")
