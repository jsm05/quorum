package vfs

import (
	"errors"
	"io"
	"io/fs"
	"math/rand/v2"
	"slices"
	"testing"
)

// Shared helpers.

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func writeFile(t *testing.T, f FS, name, data string, sync bool) {
	t.Helper()
	h, err := f.Create(name)
	must(t, err)
	_, err = h.Write([]byte(data))
	must(t, err)
	if sync {
		must(t, h.Sync())
	}
	must(t, h.Close())
}

func readFile(t *testing.T, f FS, name string) (string, bool) {
	t.Helper()
	h, err := f.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	must(t, err)
	defer h.Close()
	size, err := h.Size()
	must(t, err)
	buf := make([]byte, size)
	if size > 0 {
		_, err = h.ReadAt(buf, 0)
		must(t, err)
	}
	return string(buf), true
}

func newCrashFS(seed uint64) *CrashFS {
	return NewCrashFS(rand.New(rand.NewPCG(seed, 99)))
}

// TestConformance runs the same behaviour checks against both filesystems,
// so CrashFS behaves like the real thing whenever nothing crashes.
func TestConformance(t *testing.T) {
	impls := map[string]func(t *testing.T) FS{
		"OSFS":    func(t *testing.T) FS { return NewOSFS(t.TempDir()) },
		"CrashFS": func(t *testing.T) FS { return newCrashFS(1) },
	}
	for _, name := range []string{"OSFS", "CrashFS"} {
		newFS := impls[name]
		t.Run(name, func(t *testing.T) {
			t.Run("write, append, read", func(t *testing.T) {
				f := newFS(t)
				h, err := f.Create("a")
				must(t, err)
				_, err = h.Write([]byte("hello"))
				must(t, err)
				_, err = h.Write([]byte(" world"))
				must(t, err)
				size, err := h.Size()
				must(t, err)
				if size != 11 {
					t.Fatalf("size = %d, want 11", size)
				}
				buf := make([]byte, 5)
				_, err = h.ReadAt(buf, 6)
				must(t, err)
				if string(buf) != "world" {
					t.Fatalf("ReadAt = %q, want world", buf)
				}
				n, err := h.ReadAt(make([]byte, 10), 8)
				if n != 3 || !errors.Is(err, io.EOF) {
					t.Fatalf("short ReadAt = %d, %v; want 3, EOF", n, err)
				}
				must(t, h.Close())
			})

			t.Run("open missing file", func(t *testing.T) {
				f := newFS(t)
				if _, err := f.Open("nope"); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("Open: err = %v, want ErrNotExist", err)
				}
				if _, err := f.OpenAppend("nope"); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("OpenAppend: err = %v, want ErrNotExist", err)
				}
				if err := f.Remove("nope"); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("Remove: err = %v, want ErrNotExist", err)
				}
			})

			t.Run("open append and truncate", func(t *testing.T) {
				f := newFS(t)
				writeFile(t, f, "a", "hello world", true)
				h, err := f.OpenAppend("a")
				must(t, err)
				must(t, h.Truncate(5))
				_, err = h.Write([]byte("!"))
				must(t, err)
				must(t, h.Close())
				if got, _ := readFile(t, f, "a"); got != "hello!" {
					t.Fatalf("got %q, want hello!", got)
				}
			})

			t.Run("create replaces", func(t *testing.T) {
				f := newFS(t)
				writeFile(t, f, "a", "old contents", true)
				writeFile(t, f, "a", "new", true)
				if got, _ := readFile(t, f, "a"); got != "new" {
					t.Fatalf("got %q, want new", got)
				}
			})

			t.Run("rename and remove", func(t *testing.T) {
				f := newFS(t)
				writeFile(t, f, "a", "A", true)
				writeFile(t, f, "b", "B", true)
				must(t, f.Rename("a", "b"))
				if _, ok := readFile(t, f, "a"); ok {
					t.Fatal("a still exists after rename")
				}
				if got, _ := readFile(t, f, "b"); got != "A" {
					t.Fatalf("b = %q, want A", got)
				}
				must(t, f.Remove("b"))
				if _, ok := readFile(t, f, "b"); ok {
					t.Fatal("b still exists after remove")
				}
			})

			t.Run("directories and list", func(t *testing.T) {
				f := newFS(t)
				must(t, f.MkdirAll("data/wal"))
				writeFile(t, f, "data/wal/0002.log", "x", true)
				writeFile(t, f, "data/wal/0001.log", "y", true)
				writeFile(t, f, "data/CURRENT", "z", true)
				must(t, f.SyncDir("data/wal"))
				got, err := f.List("data/wal")
				must(t, err)
				if want := []string{"0001.log", "0002.log"}; !slices.Equal(got, want) {
					t.Fatalf("List = %v, want %v", got, want)
				}
				got, err = f.List("data")
				must(t, err)
				if want := []string{"CURRENT", "wal"}; !slices.Equal(got, want) {
					t.Fatalf("List = %v, want %v", got, want)
				}
				if _, err := f.Create("missing/dir/file"); err == nil {
					t.Fatal("Create in a missing directory succeeded")
				}
			})

			t.Run("read-only and closed handles", func(t *testing.T) {
				f := newFS(t)
				writeFile(t, f, "a", "A", true)
				h, err := f.Open("a")
				must(t, err)
				if _, err := h.Write([]byte("x")); err == nil {
					t.Fatal("write to a read-only file succeeded")
				}
				must(t, h.Close())
				if _, err := h.Size(); err == nil {
					t.Fatal("Size on a closed file succeeded")
				}
			})
		})
	}
}

// TestCrashFSDurability is T2.3: exactly what survives a crash.
func TestCrashFSDurability(t *testing.T) {
	crash := func(c *CrashFS) CrashReport {
		c.Crash()
		return c.Restart(RestartOptions{})
	}

	t.Run("unsynced write is lost", func(t *testing.T) {
		c := newCrashFS(1)
		writeFile(t, c, "f", "", true)
		must(t, c.SyncDir("."))
		h, err := c.OpenAppend("f")
		must(t, err)
		_, err = h.Write([]byte("abc"))
		must(t, err)
		rep := crash(c)
		got, ok := readFile(t, c, "f")
		if !ok || got != "" {
			t.Fatalf("got %q (exists %v), want empty file", got, ok)
		}
		if rep.LostBytes != 3 {
			t.Fatalf("LostBytes = %d, want 3", rep.LostBytes)
		}
	})

	t.Run("synced write survives, unsynced tail does not", func(t *testing.T) {
		c := newCrashFS(1)
		h, err := c.Create("f")
		must(t, err)
		_, err = h.Write([]byte("abc"))
		must(t, err)
		must(t, h.Sync())
		must(t, c.SyncDir("."))
		_, err = h.Write([]byte("def"))
		must(t, err)
		crash(c)
		if got, _ := readFile(t, c, "f"); got != "abc" {
			t.Fatalf("got %q, want abc", got)
		}
	})

	t.Run("create without directory sync is lost", func(t *testing.T) {
		c := newCrashFS(1)
		writeFile(t, c, "f", "data", true) // contents synced, name not
		rep := crash(c)
		if _, ok := readFile(t, c, "f"); ok {
			t.Fatal("file survived although its directory was never synced")
		}
		if rep.LostDirEntries != 1 {
			t.Fatalf("LostDirEntries = %d, want 1", rep.LostDirEntries)
		}
	})

	t.Run("rename without directory sync is undone", func(t *testing.T) {
		c := newCrashFS(1)
		writeFile(t, c, "tmp", "new", true)
		writeFile(t, c, "CURRENT", "old", true)
		must(t, c.SyncDir("."))
		must(t, c.Rename("tmp", "CURRENT"))
		crash(c)
		if got, _ := readFile(t, c, "CURRENT"); got != "old" {
			t.Fatalf("CURRENT = %q, want old", got)
		}
		if got, _ := readFile(t, c, "tmp"); got != "new" {
			t.Fatalf("tmp = %q, want new", got)
		}
	})

	t.Run("rename with directory sync survives", func(t *testing.T) {
		c := newCrashFS(1)
		writeFile(t, c, "tmp", "new", true)
		writeFile(t, c, "CURRENT", "old", true)
		must(t, c.SyncDir("."))
		must(t, c.Rename("tmp", "CURRENT"))
		must(t, c.SyncDir("."))
		crash(c)
		if got, _ := readFile(t, c, "CURRENT"); got != "new" {
			t.Fatalf("CURRENT = %q, want new", got)
		}
		if _, ok := readFile(t, c, "tmp"); ok {
			t.Fatal("tmp came back after a synced rename")
		}
	})

	t.Run("remove without directory sync is undone", func(t *testing.T) {
		c := newCrashFS(1)
		writeFile(t, c, "f", "keep", true)
		must(t, c.SyncDir("."))
		must(t, c.Remove("f"))
		crash(c)
		if got, _ := readFile(t, c, "f"); got != "keep" {
			t.Fatalf("got %q, want keep", got)
		}
	})

	t.Run("sync in one directory does not cover another", func(t *testing.T) {
		c := newCrashFS(1)
		must(t, c.MkdirAll("a"))
		must(t, c.MkdirAll("b"))
		writeFile(t, c, "a/f", "1", true)
		writeFile(t, c, "b/f", "2", true)
		must(t, c.SyncDir("a"))
		crash(c)
		if _, ok := readFile(t, c, "a/f"); !ok {
			t.Fatal("a/f lost although a was synced")
		}
		if _, ok := readFile(t, c, "b/f"); ok {
			t.Fatal("b/f survived although b was never synced")
		}
	})

	t.Run("without tearing the unsynced tail is dropped entirely", func(t *testing.T) {
		for seed := uint64(1); seed <= 50; seed++ {
			c := newCrashFS(seed)
			tornSetup(t, c)
			crash(c)
			if got, _ := readFile(t, c, "f"); len(got) != 100 {
				t.Fatalf("seed %d: length %d, want 100", seed, len(got))
			}
		}
	})

	t.Run("torn tail keeps a prefix of the unsynced bytes", func(t *testing.T) {
		strictlyBetween := 0
		for seed := uint64(1); seed <= 50; seed++ {
			c := newCrashFS(seed)
			tornSetup(t, c)
			c.Crash()
			rep := c.Restart(RestartOptions{Tear: true})
			got, _ := readFile(t, c, "f")
			if len(got) < 100 || len(got) > 200 {
				t.Fatalf("seed %d: length %d, want 100 to 200", seed, len(got))
			}
			if got != tornWant[:len(got)] {
				t.Fatalf("seed %d: kept bytes are not a prefix of what was written", seed)
			}
			if len(got) > 100 && len(got) < 200 {
				strictlyBetween++
				if rep.TornFiles != 1 {
					t.Fatalf("seed %d: TornFiles = %d, want 1", seed, rep.TornFiles)
				}
			}
		}
		if strictlyBetween == 0 {
			t.Fatal("tearing never kept a partial tail in 50 seeds")
		}
	})

	t.Run("handles from before the crash stop working", func(t *testing.T) {
		c := newCrashFS(1)
		h, err := c.Create("f")
		must(t, err)
		c.Crash()
		if _, err := c.Open("f"); !errors.Is(err, ErrCrashed) {
			t.Fatalf("Open while crashed: err = %v, want ErrCrashed", err)
		}
		if _, err := h.Write([]byte("x")); !errors.Is(err, ErrCrashed) {
			t.Fatalf("Write while crashed: err = %v, want ErrCrashed", err)
		}
		c.Restart(RestartOptions{})
		if _, err := h.Write([]byte("x")); !errors.Is(err, ErrCrashed) {
			t.Fatalf("Write on an old handle after restart: err = %v, want ErrCrashed", err)
		}
	})
}

// tornWant is what tornSetup writes: 100 synced bytes then 100 unsynced.
var tornWant = func() string {
	b := make([]byte, 200)
	for i := range b {
		b[i] = byte('a' + i%26)
	}
	return string(b)
}()

func tornSetup(t *testing.T, c *CrashFS) File {
	t.Helper()
	h, err := c.Create("f")
	must(t, err)
	_, err = h.Write([]byte(tornWant[:100]))
	must(t, err)
	must(t, h.Sync())
	must(t, c.SyncDir("."))
	_, err = h.Write([]byte(tornWant[100:]))
	must(t, err)
	return h
}

// script is a fixed sequence of filesystem steps, shaped like writing a
// file and installing it with a rename (what the LSM manifest will do).
// It stops at the first error and returns it.
func script(f FS) error {
	writeAll := func(name string, parts ...string) error {
		h, err := f.Create(name)
		if err != nil {
			return err
		}
		for _, p := range parts {
			if _, err := h.Write([]byte(p)); err != nil {
				return err
			}
		}
		if err := h.Sync(); err != nil {
			return err
		}
		return h.Close()
	}
	steps := []func() error{
		func() error { return f.MkdirAll("db") },
		func() error { return writeAll("db/CURRENT", "v1") },
		func() error { return f.SyncDir("db") },
		func() error { return writeAll("db/CURRENT.tmp", "v2-part1", "-part2") },
		func() error { return f.Rename("db/CURRENT.tmp", "db/CURRENT") },
		func() error { return f.SyncDir("db") },
		func() error { return f.Remove("db/CURRENT") },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

// snapshot returns every file under db/ and its contents.
func snapshot(t *testing.T, c *CrashFS) map[string]string {
	t.Helper()
	out := map[string]string{}
	names, err := c.List("db")
	if err != nil {
		return out // directory not created yet
	}
	for _, n := range names {
		data, _ := readFile(t, c, "db/"+n)
		out[n] = data
	}
	return out
}

// TestCrashPoint is T2.4: an armed crash point fails exactly the (k+1)th
// state-changing operation, and the state after restart is exactly what a
// crash right after the first k operations leaves.
//
// The expected state comes from an independent route: a wrapper that stops
// the script after k operations, followed by a plain Crash.
func TestCrashPoint(t *testing.T) {
	full := newCrashFS(1)
	must(t, script(full))
	total := full.Ops()
	if total < 10 {
		t.Fatalf("script did only %d operations; expected at least 10", total)
	}

	for k := 0; k <= total; k++ {
		armed := newCrashFS(1)
		armed.CrashAfter(k)
		fired := 0
		armed.OnCrash(func() { fired++ })
		err := script(armed)

		if k < total {
			if !errors.Is(err, ErrCrashed) {
				t.Fatalf("k=%d: script err = %v, want ErrCrashed", k, err)
			}
			if fired != 1 || !armed.Crashed() || armed.Ops() != k {
				t.Fatalf("k=%d: fired=%d crashed=%v ops=%d, want 1, true, %d", k, fired, armed.Crashed(), armed.Ops(), k)
			}
		} else {
			must(t, err) // a crash point past the end never fires
			if fired != 0 {
				t.Fatalf("k=%d: OnCrash fired although the script finished", k)
			}
			armed.Crash()
		}
		armed.Restart(RestartOptions{})

		ref := newCrashFS(1)
		_ = script(&stopAfter{FS: ref, left: k})
		ref.Crash()
		ref.Restart(RestartOptions{})

		if got, want := snapshot(t, armed), snapshot(t, ref); !mapsEqual(got, want) {
			t.Fatalf("k=%d: after restart %v, want %v", k, got, want)
		}
	}
}

var errStop = errors.New("stopped")

// stopAfter wraps an FS and fails every state-changing call after the first
// left of them. It counts the same calls CrashFS counts.
type stopAfter struct {
	FS
	left int
}

func (s *stopAfter) take() error {
	if s.left == 0 {
		return errStop
	}
	s.left--
	return nil
}

func (s *stopAfter) Create(name string) (File, error) {
	if err := s.take(); err != nil {
		return nil, err
	}
	h, err := s.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &stopAfterFile{File: h, s: s}, nil
}
func (s *stopAfter) Remove(name string) error {
	if err := s.take(); err != nil {
		return err
	}
	return s.FS.Remove(name)
}
func (s *stopAfter) Rename(a, b string) error {
	if err := s.take(); err != nil {
		return err
	}
	return s.FS.Rename(a, b)
}
func (s *stopAfter) MkdirAll(dir string) error {
	if err := s.take(); err != nil {
		return err
	}
	return s.FS.MkdirAll(dir)
}
func (s *stopAfter) SyncDir(dir string) error {
	if err := s.take(); err != nil {
		return err
	}
	return s.FS.SyncDir(dir)
}

type stopAfterFile struct {
	File
	s *stopAfter
}

func (f *stopAfterFile) Write(p []byte) (int, error) {
	if err := f.s.take(); err != nil {
		return 0, err
	}
	return f.File.Write(p)
}
func (f *stopAfterFile) Sync() error {
	if err := f.s.take(); err != nil {
		return err
	}
	return f.File.Sync()
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}
