//go:build quorum_bugs

package bugs

import (
	"os"
	"strings"
)

// Enabled reports whether this build can turn planted bugs on.
const Enabled = true

var active = parse(os.Getenv("QUORUM_BUGS"))

func parse(s string) map[ID]bool {
	m := map[ID]bool{}
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			m[ID(f)] = true
		}
	}
	return m
}

// On reports whether a planted bug is turned on.
func On(id ID) bool { return active[id] }

// Set replaces the active bugs. Tests use it to switch bugs one at a time.
// It is not safe to call while other goroutines call On.
func Set(ids ...ID) {
	active = map[ID]bool{}
	for _, id := range ids {
		active[id] = true
	}
}
