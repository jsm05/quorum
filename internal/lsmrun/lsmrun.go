// Package lsmrun is the production shell around the LSM engine: a mutex so
// many goroutines can share it, and a background goroutine that runs
// compactions. The engine itself (internal/lsm) stays single-threaded and
// deterministic; the simulator calls it directly and compacts inline.
//
// Writes stall while L0 is at its limit and resume when the background
// worker's compaction brings it down. That is the backpressure a real
// engine needs: without it, a write burst grows L0 without bound and every
// read pays for every L0 table.
package lsmrun

import (
	"errors"
	"sync"

	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/vfs"
)

// Store is safe for use from many goroutines.
type Store struct {
	mu     sync.Mutex
	cond   *sync.Cond // signalled after every compaction and on Close
	db     *lsm.DB
	err    error // a failed compaction; the store refuses further work
	closed bool
	paused bool // tests: hold the worker
	stalls int  // Apply calls that had to wait

	wake chan struct{} // nudges the worker; buffered, never blocks
	done chan struct{} // closed when the worker exits
}

// Open opens the engine with maintenance handed to a background goroutine.
func Open(fs vfs.FS, dir string, opts lsm.Options) (*Store, error) {
	opts.ManualMaintenance = true
	db, err := lsm.Open(fs, dir, opts)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, wake: make(chan struct{}, 1), done: make(chan struct{})}
	s.cond = sync.NewCond(&s.mu)
	go s.worker()
	s.nudge()
	return s, nil
}

func (s *Store) nudge() {
	select {
	case s.wake <- struct{}{}:
	default: // a nudge is already pending
	}
}

// worker runs compactions until none is due, then sleeps until nudged.
// It holds the lock for each compaction: simple, and writers are waiting
// for exactly this anyway. Letting writes run alongside a compaction is a
// later optimisation.
func (s *Store) worker() {
	defer close(s.done)
	for range s.wake {
		s.mu.Lock()
		for !s.closed && !s.paused && s.err == nil && s.db.NeedsMaintenance() {
			if _, err := s.db.MaintenanceStep(); err != nil {
				s.err = err
			}
			s.cond.Broadcast()
		}
		closed := s.closed
		s.mu.Unlock()
		if closed {
			return
		}
	}
}

// Apply writes a batch, waiting first while the engine is stalled.
func (s *Store) Apply(b *lsm.Batch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	counted := false
	for {
		if s.closed {
			return lsm.ErrClosed
		}
		if s.err != nil {
			return s.err
		}
		err := s.db.Apply(b)
		if !errors.Is(err, lsm.ErrWriteStall) {
			s.nudge() // the write may have flushed and made a compaction due
			return err
		}
		if !counted {
			s.stalls++
			counted = true
		}
		s.nudge()
		s.cond.Wait()
	}
}

// Get reads the newest value of key.
func (s *Store) Get(key []byte) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false, lsm.ErrClosed
	}
	return s.db.Get(key)
}

// Metrics returns the engine's counters.
func (s *Store) Metrics() lsm.Metrics {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db.Metrics()
}

// Stalls returns how many Apply calls had to wait for a compaction.
func (s *Store) Stalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stalls
}

// PauseMaintenance stops the worker after its current compaction (tests).
func (s *Store) PauseMaintenance() {
	s.mu.Lock()
	s.paused = true
	s.mu.Unlock()
}

// ResumeMaintenance lets the worker run again.
func (s *Store) ResumeMaintenance() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.paused = false
	if !s.closed { // nudges happen under the lock, so never after Close closes wake
		s.nudge()
	}
}

// Close stops the worker and closes the engine. Waiting writers get
// ErrClosed.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return lsm.ErrClosed
	}
	s.closed = true
	s.cond.Broadcast()
	s.mu.Unlock()
	close(s.wake)
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db.Close()
}
