package lsmrun

import (
	"fmt"
	"testing"
	"time"

	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/vfs"
)

func opts() lsm.Options {
	return lsm.Options{MemtableSize: 1024, L0CompactionTrigger: 2, L0StopWrites: 3, BaseLevelSize: 64 << 10, NoSync: true}
}

func put(t *testing.T, s *Store, i int) {
	t.Helper()
	b := &lsm.Batch{}
	b.Put([]byte(fmt.Sprintf("key%05d", i)), make([]byte, 200))
	if err := s.Apply(b); err != nil {
		t.Error(err)
	}
}

// T9.11: with maintenance paused, writes stop at the L0 limit; once the
// background worker runs a compaction they go on. Run with -race.
func TestWriteStall(t *testing.T) {
	s, err := Open(vfs.NewOSFS(t.TempDir()), "db", opts())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.PauseMaintenance()

	done := make(chan int)
	go func() {
		i := 0
		for ; i < 200; i++ {
			put(t, s, i)
		}
		done <- i
	}()

	// The writer must block once L0 is full.
	deadline := time.Now().Add(5 * time.Second)
	for s.Stalls() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("writer never stalled with maintenance paused")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-done:
		t.Fatal("writer finished while maintenance was paused")
	case <-time.After(100 * time.Millisecond):
	}
	if l0 := s.Metrics().FilesPerLevel[0]; l0 != opts().L0StopWrites {
		t.Fatalf("stalled with %d L0 tables, want %d", l0, opts().L0StopWrites)
	}

	s.ResumeMaintenance()
	select {
	case n := <-done:
		if n != 200 {
			t.Fatalf("writer stopped after %d writes", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("writer still stalled after maintenance resumed")
	}
	// The writer's last flush can fill L0 to the limit again just as it
	// finishes; background compaction then brings it back down. Wait for
	// that instead of reading L0 at one instant (flaky in CI, 28 Nov 2026).
	m := s.Metrics()
	for deadline := time.Now().Add(5 * time.Second); m.FilesPerLevel[0] >= opts().L0StopWrites && time.Now().Before(deadline); m = s.Metrics() {
		time.Sleep(time.Millisecond)
	}
	if m.Compactions == 0 || m.FilesPerLevel[0] >= opts().L0StopWrites {
		t.Fatalf("after the stall: %d compactions, %d L0 tables", m.Compactions, m.FilesPerLevel[0])
	}
	for i := 0; i < 200; i++ {
		if _, ok, err := s.Get([]byte(fmt.Sprintf("key%05d", i))); err != nil || !ok {
			t.Fatalf("key %d missing after the stall: %v", i, err)
		}
	}
}

// Readers and writers from many goroutines while compaction runs in the
// background: every acknowledged write is readable.
func TestConcurrentUse(t *testing.T) {
	s, err := Open(vfs.NewOSFS(t.TempDir()), "db", opts())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	errs := make(chan error, 4)
	for w := 0; w < 4; w++ {
		go func(w int) {
			for i := 0; i < 100; i++ {
				k := []byte(fmt.Sprintf("w%d-%03d", w, i))
				b := &lsm.Batch{}
				b.Put(k, []byte("v"))
				if err := s.Apply(b); err != nil {
					errs <- err
					return
				}
				if _, ok, err := s.Get(k); err != nil || !ok {
					errs <- fmt.Errorf("own write %s not readable: %v", k, err)
					return
				}
			}
			errs <- nil
		}(w)
	}
	for w := 0; w < 4; w++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}
