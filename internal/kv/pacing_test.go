package kv

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jsm05/quorum/internal/lsm"
)

// M16: with step compaction (A5) the server calls Maintain once per loop
// turn, and since M16 a turn can apply 256 entries. A fixed 64 KiB step per
// turn then falls behind the writes, L0 fills up, and a write runs whole
// compactions inside Apply: 400 to 900 ms loop turns at peak, measured on
// the 2-vCPU build VM, and the p99 tail on the 4-vCPU runner. Compaction must
// keep pace with what was written, so no write ever stalls.
func TestCompactionKeepsPaceWithBatchedWrites(t *testing.T) {
	opts := lsm.Options{MemtableSize: 64 << 10, BaseLevelSize: 256 << 10, TableSize: 64 << 10, DisableWAL: true, ManualMaintenance: true}
	sm, err := OpenLsmSM(newCrashFS(1), smDir, 5, opts)
	mustT(t, err)
	pad := strings.Repeat("x", 1000)
	for i := 1; i <= 20000; i++ {
		sm.Apply(uint64(i), 1, Encode(Command{Kind: CmdPut, Key: fmt.Sprintf("k%05d", i%5000), Item: Item{"pad": S(pad)}}))
		if i%256 == 0 { // one loop turn: a batch, then one Maintain
			sm.Maintain()
		}
	}
	mustT(t, sm.Err())
	if n := sm.WriteStalls(); n != 0 {
		t.Fatalf("%d writes found L0 full and compacted inside Apply; compaction did not keep pace", n)
	}
}
