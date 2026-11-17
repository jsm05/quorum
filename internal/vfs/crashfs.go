package vfs

import (
	"bytes"
	"io"
	"io/fs"
	"math/rand/v2"
	"path"
	"slices"
)

// CrashFS is an in-memory filesystem that forgets everything not made
// durable when it crashes. See the package doc for exactly what it keeps.
//
// It keeps two views of the namespace:
//
//	live     what a running program sees right now
//	durable  what would be found after a crash
//
// A directory's entries are copied from live to durable by SyncDir. Each
// file's bytes are copied to its own durable copy by Sync. Restart throws
// the live view away and rebuilds it from the durable one.
//
// CrashFS is not safe for use from several goroutines. The simulator that
// uses it is single-threaded.
type CrashFS struct {
	rng *rand.Rand

	dirs    map[string]bool
	live    map[string]*inode
	durable map[string]*inode

	gen     int  // bumped on every crash; older file handles stop working
	crashed bool // between Crash and Restart

	armed   bool // a crash point is set
	left    int  // operations allowed before the crash point fires
	ops     int  // state-changing operations that succeeded
	onCrash func()
}

// inode is one file's contents.
type inode struct {
	data   []byte // what reads see now
	synced []byte // what survives a crash (a separate copy, never aliased)
	// dirtyFrom is the lowest offset changed since the last Sync. Bytes
	// before it are identical in data and synced, so Sync only copies the
	// rest. Without this every Sync would copy the whole file, and a long
	// WAL would make the simulator quadratic.
	dirtyFrom int
}

func (ino *inode) markDirty(off int) { ino.dirtyFrom = min(ino.dirtyFrom, off) }

// RestartOptions controls what a crash does to unsynced data.
type RestartOptions struct {
	// Tear keeps a random prefix of each file's unsynced tail instead of
	// dropping all of it, like a write that was half on disk at power loss.
	Tear bool
}

// CrashReport describes what the last Restart threw away.
type CrashReport struct {
	LostDirEntries int // names whose create, rename or remove was undone
	LostBytes      int // unsynced bytes dropped from surviving files
	TornFiles      int // files that kept part, but not all, of their unsynced tail
}

// NewCrashFS returns an empty filesystem. rng decides torn-write lengths.
func NewCrashFS(rng *rand.Rand) *CrashFS {
	return &CrashFS{
		rng:     rng,
		dirs:    map[string]bool{".": true},
		live:    map[string]*inode{},
		durable: map[string]*inode{},
	}
}

func clean(name string) string { return path.Clean(name) }

// alive returns ErrCrashed while the filesystem is down.
func (c *CrashFS) alive() error {
	if c.crashed {
		return ErrCrashed
	}
	return nil
}

// step is called by every state-changing operation once it has checked its
// arguments and just before it changes anything. This is where an armed
// crash point fires, so the operation it fires on never happens.
func (c *CrashFS) step() error {
	if c.crashed {
		return ErrCrashed
	}
	if c.armed {
		if c.left == 0 {
			c.Crash()
			if c.onCrash != nil {
				c.onCrash()
			}
			return ErrCrashed
		}
		c.left--
	}
	c.ops++
	return nil
}

func notExist(op, name string) error {
	return &fs.PathError{Op: op, Path: name, Err: fs.ErrNotExist}
}

func (c *CrashFS) Create(name string) (File, error) {
	if err := c.alive(); err != nil {
		return nil, err
	}
	p := clean(name)
	if !c.dirs[path.Dir(p)] {
		return nil, notExist("create", name)
	}
	if err := c.step(); err != nil {
		return nil, err
	}
	ino, ok := c.live[p]
	if ok {
		ino.data = nil // truncate in place, like O_TRUNC; not durable until Sync
		ino.markDirty(0)
	} else {
		ino = &inode{}
		c.live[p] = ino
	}
	return &crashFile{fs: c, ino: ino, gen: c.gen}, nil
}

func (c *CrashFS) OpenAppend(name string) (File, error) { return c.open("open", name, false) }
func (c *CrashFS) Open(name string) (File, error)       { return c.open("open", name, true) }

func (c *CrashFS) open(op, name string, readOnly bool) (File, error) {
	if err := c.alive(); err != nil {
		return nil, err
	}
	ino, ok := c.live[clean(name)]
	if !ok {
		return nil, notExist(op, name)
	}
	return &crashFile{fs: c, ino: ino, gen: c.gen, readOnly: readOnly}, nil
}

func (c *CrashFS) Remove(name string) error {
	if err := c.alive(); err != nil {
		return err
	}
	p := clean(name)
	if _, ok := c.live[p]; !ok {
		return notExist("remove", name)
	}
	if err := c.step(); err != nil {
		return err
	}
	delete(c.live, p)
	return nil
}

func (c *CrashFS) Rename(oldname, newname string) error {
	if err := c.alive(); err != nil {
		return err
	}
	from, to := clean(oldname), clean(newname)
	ino, ok := c.live[from]
	if !ok {
		return notExist("rename", oldname)
	}
	if !c.dirs[path.Dir(to)] {
		return notExist("rename", newname)
	}
	if err := c.step(); err != nil {
		return err
	}
	delete(c.live, from)
	c.live[to] = ino
	return nil
}

func (c *CrashFS) List(dir string) ([]string, error) {
	if err := c.alive(); err != nil {
		return nil, err
	}
	d := clean(dir)
	if !c.dirs[d] {
		return nil, notExist("list", dir)
	}
	var names []string
	for p := range c.live {
		if path.Dir(p) == d {
			names = append(names, path.Base(p))
		}
	}
	for p := range c.dirs {
		if p != d && path.Dir(p) == d {
			names = append(names, path.Base(p))
		}
	}
	slices.Sort(names) // map order is random; sorting makes List repeatable
	return names, nil
}

func (c *CrashFS) MkdirAll(dir string) error {
	if err := c.alive(); err != nil {
		return err
	}
	if err := c.step(); err != nil {
		return err
	}
	for d := clean(dir); !c.dirs[d]; d = path.Dir(d) {
		c.dirs[d] = true
	}
	return nil
}

func (c *CrashFS) SyncDir(dir string) error {
	if err := c.alive(); err != nil {
		return err
	}
	d := clean(dir)
	if !c.dirs[d] {
		return notExist("syncdir", dir)
	}
	if err := c.step(); err != nil {
		return err
	}
	// Make the durable view of this directory equal the live one.
	for p := range c.durable {
		if path.Dir(p) == d {
			delete(c.durable, p)
		}
	}
	for p, ino := range c.live {
		if path.Dir(p) == d {
			c.durable[p] = ino
		}
	}
	return nil
}

// Ops returns how many state-changing operations have succeeded so far.
// Create, Write, Sync, Truncate, Remove, Rename, MkdirAll and SyncDir count.
// Opening, reading, listing and closing do not.
func (c *CrashFS) Ops() int { return c.ops }

// CrashAfter arms a crash point: after n more state-changing operations
// succeed, the next one fails with ErrCrashed and the filesystem crashes.
func (c *CrashFS) CrashAfter(n int) {
	c.armed = true
	c.left = n
}

// Disarm removes an armed crash point, if any.
func (c *CrashFS) Disarm() { c.armed = false }

// OnCrash sets a function called when an armed crash point fires. The
// simulator uses it to kill the node at that moment.
func (c *CrashFS) OnCrash(f func()) { c.onCrash = f }

// Crash stops the filesystem now. Every call fails with ErrCrashed until
// Restart.
func (c *CrashFS) Crash() {
	if c.crashed {
		return
	}
	c.crashed = true
	c.armed = false
	c.gen++
}

// Crashed reports whether the filesystem is down.
func (c *CrashFS) Crashed() bool { return c.crashed }

// Restart brings the filesystem back with only its durable state.
func (c *CrashFS) Restart(opts RestartOptions) CrashReport {
	c.Crash()
	var rep CrashReport

	// Names that differ between the two views are directory operations
	// that are about to be undone.
	for p, ino := range c.live {
		if c.durable[p] != ino {
			rep.LostDirEntries++
		}
	}
	for p := range c.durable {
		if _, ok := c.live[p]; !ok {
			rep.LostDirEntries++
		}
	}

	// Rebuild every surviving file from its synced bytes. Paths are visited
	// in sorted order so the random torn lengths are the same on every run.
	paths := make([]string, 0, len(c.durable))
	for p := range c.durable {
		paths = append(paths, p)
	}
	slices.Sort(paths)

	c.live = make(map[string]*inode, len(paths))
	seen := map[*inode]bool{}
	for _, p := range paths {
		ino := c.durable[p]
		c.live[p] = ino
		if seen[ino] {
			continue
		}
		seen[ino] = true

		keep := ino.synced
		if opts.Tear && len(ino.data) > len(ino.synced) && bytes.HasPrefix(ino.data, ino.synced) {
			extra := len(ino.data) - len(ino.synced)
			k := c.rng.IntN(extra + 1)
			keep = ino.data[:len(ino.synced)+k]
			if k > 0 && k < extra {
				rep.TornFiles++
			}
		}
		rep.LostBytes += max(0, len(ino.data)-len(keep))
		ino.data = bytes.Clone(keep)
		ino.synced = bytes.Clone(keep)
		ino.dirtyFrom = len(keep)
	}

	c.crashed = false
	return rep
}

// crashFile is an open handle. It stops working after a crash, even once
// the filesystem has restarted, like a file descriptor in a dead process.
type crashFile struct {
	fs       *CrashFS
	ino      *inode
	gen      int
	readOnly bool
	closed   bool
}

func (f *crashFile) usable() error {
	if f.fs.crashed || f.gen != f.fs.gen {
		return ErrCrashed
	}
	if f.closed {
		return fs.ErrClosed
	}
	return nil
}

func (f *crashFile) Write(p []byte) (int, error) {
	if err := f.usable(); err != nil {
		return 0, err
	}
	if f.readOnly {
		return 0, ErrReadOnly
	}
	if err := f.fs.step(); err != nil {
		return 0, err
	}
	f.ino.markDirty(len(f.ino.data))
	f.ino.data = append(f.ino.data, p...)
	return len(p), nil
}

func (f *crashFile) ReadAt(p []byte, off int64) (int, error) {
	if err := f.usable(); err != nil {
		return 0, err
	}
	if off >= int64(len(f.ino.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.ino.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *crashFile) Sync() error {
	if err := f.usable(); err != nil {
		return err
	}
	if err := f.fs.step(); err != nil {
		return err
	}
	ino := f.ino
	ino.synced = append(ino.synced[:ino.dirtyFrom], ino.data[ino.dirtyFrom:]...)
	ino.dirtyFrom = len(ino.data)
	return nil
}

func (f *crashFile) Truncate(size int64) error {
	if err := f.usable(); err != nil {
		return err
	}
	if f.readOnly {
		return ErrReadOnly
	}
	if err := f.fs.step(); err != nil {
		return err
	}
	f.ino.markDirty(int(min(size, int64(len(f.ino.data)))))
	if size <= int64(len(f.ino.data)) {
		f.ino.data = f.ino.data[:size]
	} else {
		f.ino.data = append(f.ino.data, make([]byte, size-int64(len(f.ino.data)))...)
	}
	return nil
}

func (f *crashFile) Size() (int64, error) {
	if err := f.usable(); err != nil {
		return 0, err
	}
	return int64(len(f.ino.data)), nil
}

func (f *crashFile) Close() error {
	if err := f.usable(); err != nil {
		return err
	}
	f.closed = true
	return nil
}
