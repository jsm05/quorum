package chaos

import "testing"

// Ports come from a 12,768-port range at random, and a 5-node run takes
// ten. Before this test, two of them could be the same: seed 78 of the
// M16 snapshot-fix campaign gave node 5 the port node 2 already listened
// on, node 5 exited at startup and the run was reported as Stuck.
func TestFreePortNeverRepeats(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 3000; i++ {
		p, err := FreePort()
		if err != nil {
			t.Fatal(err)
		}
		if seen[p] {
			t.Fatalf("pick %d: port %s handed out twice", i, p)
		}
		seen[p] = true
	}
}
