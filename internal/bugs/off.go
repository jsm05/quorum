//go:build !quorum_bugs

package bugs

// Enabled reports whether this build can turn planted bugs on.
const Enabled = false

// On reports whether a planted bug is turned on. Without the quorum_bugs
// build tag it is always false.
func On(ID) bool { return false }
