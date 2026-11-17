package kv

// Eval reports whether cond holds for an item (exists says whether the item
// exists at all). A nil condition always holds.
func Eval(c *Cond, it Item, exists bool) (bool, error) { panic("not implemented") }

// ApplyUpdate returns the item after an update, or an error and no change.
func ApplyUpdate(it Item, u Update) (Item, error) { panic("not implemented") }

// Encode serialises a command for the log.
func Encode(c Command) []byte { panic("not implemented") }

// Decode parses a command from the log.
func Decode(b []byte) (Command, error) { panic("not implemented") }

// MemSM is the in-memory state machine.
type MemSM struct{}

// NewMemSM returns an empty state machine keeping at most maxSessions.
func NewMemSM(maxSessions int) *MemSM { panic("not implemented") }

// Apply applies the command at a log index and returns its result.
func (m *MemSM) Apply(index uint64, data []byte) Result { panic("not implemented") }

// Get reads an item from local state.
func (m *MemSM) Get(key string) (Item, bool) { panic("not implemented") }

// Applied returns the last index applied.
func (m *MemSM) Applied() uint64 { panic("not implemented") }

// Hash returns a deterministic hash of the whole state.
func (m *MemSM) Hash() uint64 { panic("not implemented") }

// Sessions returns the number of live sessions.
func (m *MemSM) Sessions() int { panic("not implemented") }
