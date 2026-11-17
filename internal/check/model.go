package check

// Item is the model's state for one key: either absent, or present with an
// integer v. It is a plain value, so two states are equal exactly when ==
// says so. Porcupine relies on that.
type Item struct {
	Exists bool
	V      int64
}

// Step is the sequential specification of the store, for a single key.
//
// Given the state before an operation, the operation's input and the output
// the client saw, it reports whether that output is possible from that state,
// and what the state becomes afterwards.
func Step(s Item, in Input, out Output) (bool, Item) {
	panic("not implemented")
}
