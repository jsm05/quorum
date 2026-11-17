package sim

import (
	"io"
	"math/rand/v2"
	"time"
)

// Stream names an independent source of randomness inside a run.
type Stream uint64

const (
	StreamNetwork  Stream = 1
	StreamNemesis  Stream = 2
	StreamClients  Stream = 3
	StreamWorkload Stream = 4
	streamNodeBase Stream = 1000
	streamDiskBase Stream = 2000
)

// NodeStream is the randomness given to node id's own code.
func NodeStream(id NodeID) Stream { return streamNodeBase + Stream(id) }

// DiskStream is the randomness used by node id's CrashFS.
func DiskStream(id NodeID) Stream { return streamDiskBase + Stream(id) }

// World is the virtual clock and the queue of events.
type World struct{}

// NewWorld returns a world at time 0 for the given seed.
func NewWorld(seed uint64) *World { panic("not implemented") }

func (w *World) Seed() uint64                                            { panic("not implemented") }
func (w *World) Now() time.Duration                                      { panic("not implemented") }
func (w *World) Rand(s Stream) *rand.Rand                                { panic("not implemented") }
func (w *World) At(at time.Duration, kind string, a, b int, fn func())   { panic("not implemented") }
func (w *World) After(d time.Duration, kind string, a, b int, fn func()) { panic("not implemented") }
func (w *World) Step() bool                                              { panic("not implemented") }
func (w *World) RunUntil(t time.Duration)                                { panic("not implemented") }
func (w *World) Events() uint64                                          { panic("not implemented") }
func (w *World) Hash() uint64                                            { panic("not implemented") }
func (w *World) SetTrace(out io.Writer)                                  { panic("not implemented") }
func (w *World) Logf(format string, args ...any)                         { panic("not implemented") }
