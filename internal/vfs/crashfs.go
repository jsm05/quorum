package vfs

import "math/rand/v2"

// CrashFS is an in-memory filesystem that forgets everything not made
// durable when it crashes. See the package doc for exactly what it keeps.
type CrashFS struct{}

// RestartOptions controls what a crash does to unsynced data.
type RestartOptions struct {
	// Tear keeps a random prefix of each file's unsynced tail instead of
	// dropping all of it, like a write that was half on disk at power loss.
	Tear bool
}

// CrashReport describes what the last Restart threw away.
type CrashReport struct {
	LostDirEntries int // names whose create, rename or remove was undone
	LostBytes      int // unsynced bytes dropped
	TornFiles      int // files that kept part of their unsynced tail
}

// NewCrashFS returns an empty filesystem. rng decides torn-write lengths.
func NewCrashFS(rng *rand.Rand) *CrashFS { panic("not implemented") }

func (c *CrashFS) Create(name string) (File, error)     { panic("not implemented") }
func (c *CrashFS) OpenAppend(name string) (File, error) { panic("not implemented") }
func (c *CrashFS) Open(name string) (File, error)       { panic("not implemented") }
func (c *CrashFS) Remove(name string) error             { panic("not implemented") }
func (c *CrashFS) Rename(oldname, newname string) error { panic("not implemented") }
func (c *CrashFS) List(dir string) ([]string, error)    { panic("not implemented") }
func (c *CrashFS) MkdirAll(dir string) error            { panic("not implemented") }
func (c *CrashFS) SyncDir(dir string) error             { panic("not implemented") }

// Ops returns how many state-changing operations have succeeded so far.
func (c *CrashFS) Ops() int { panic("not implemented") }

// CrashAfter arms a crash point: after n more state-changing operations
// succeed, the next one fails with ErrCrashed and the filesystem crashes.
func (c *CrashFS) CrashAfter(n int) { panic("not implemented") }

// OnCrash sets a function called when an armed crash point fires.
func (c *CrashFS) OnCrash(f func()) { panic("not implemented") }

// Crash stops the filesystem now. Every call fails with ErrCrashed until
// Restart.
func (c *CrashFS) Crash() { panic("not implemented") }

// Crashed reports whether the filesystem is down.
func (c *CrashFS) Crashed() bool { panic("not implemented") }

// Restart brings the filesystem back with only its durable state.
func (c *CrashFS) Restart(opts RestartOptions) CrashReport { panic("not implemented") }
