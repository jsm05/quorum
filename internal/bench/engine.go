package bench

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jsm05/quorum/internal/lsm"
	"github.com/jsm05/quorum/internal/vfs"
)

// EngineResult is the engine-only part of EVAL 7.
type EngineResult struct {
	Keys            int     `json:"keys"`
	ValueBytes      int     `json:"value_bytes"`
	LoadSeconds     float64 `json:"load_seconds"`
	FilesPerLevel   []int   `json:"files_per_level"`
	WriteAmp        float64 `json:"write_amp"`
	SpaceAmp        float64 `json:"space_amp"`
	ReadPresent     Summary `json:"read_present"`
	ReadAbsent      Summary `json:"read_absent"`
	BlocksPerAbsent float64 `json:"blocks_per_absent_lookup"`          // with bloom filters
	BlocksNoBloom   float64 `json:"blocks_per_absent_lookup_no_bloom"` // filters ignored
	TablesPerAbsent float64 `json:"tables_probed_per_absent_lookup"`
}

func ekey(i int) []byte { return []byte(fmt.Sprintf("acct#%08d", i)) }

// EngineBench loads keys values into a fresh engine in dir (random order,
// batches of 100, default sizes), then times point reads of present and
// absent keys, and counts data blocks read per absent lookup with and
// without the bloom filters.
func EngineBench(dir string, keys, valueBytes int) (EngineResult, error) {
	r := EngineResult{Keys: keys, ValueBytes: valueBytes}
	fs := vfs.NewOSFS(dir)
	db, err := lsm.Open(fs, "db", lsm.Options{NoSync: true})
	if err != nil {
		return r, err
	}
	rng := rand.New(rand.NewPCG(1, 1))
	order := rng.Perm(keys)
	val := make([]byte, valueBytes)
	start := time.Now()
	for i := 0; i < keys; i += 100 {
		b := &lsm.Batch{}
		for _, k := range order[i:min(i+100, keys)] {
			b.Put(ekey(k), val)
		}
		if err := db.Apply(b); err != nil {
			return r, err
		}
	}
	if err := db.Flush(); err != nil {
		return r, err
	}
	r.LoadSeconds = time.Since(start).Seconds()
	m := db.Metrics()
	r.WriteAmp = m.WriteAmp()
	r.FilesPerLevel = m.FilesPerLevel[:]
	if r.SpaceAmp, err = db.SpaceAmp(); err != nil {
		return r, err
	}
	const lookups = 20000
	var present, absent Hist
	for i := 0; i < lookups; i++ {
		k := ekey(rng.IntN(keys))
		t0 := time.Now()
		if _, ok, err := db.Get(k); err != nil || !ok {
			return r, fmt.Errorf("present key %s: %v %v", k, ok, err)
		}
		present.Record(time.Since(t0))
	}
	before := db.Metrics()
	for i := 0; i < lookups; i++ {
		k := []byte(fmt.Sprintf("acct#%08d-absent", rng.IntN(keys)))
		t0 := time.Now()
		if _, ok, err := db.Get(k); err != nil || ok {
			return r, fmt.Errorf("absent key %s: %v %v", k, ok, err)
		}
		absent.Record(time.Since(t0))
	}
	after := db.Metrics()
	r.ReadPresent, r.ReadAbsent = present.Summary(), absent.Summary()
	r.BlocksPerAbsent = float64(after.BlockReads-before.BlockReads) / lookups
	r.TablesPerAbsent = float64(after.TablesProbed-before.TablesProbed) / lookups
	if err := db.Close(); err != nil {
		return r, err
	}
	// The same lookups with the filters ignored.
	db, err = lsm.Open(fs, "db", lsm.Options{NoSync: true, IgnoreBloom: true})
	if err != nil {
		return r, err
	}
	defer db.Close()
	before = db.Metrics()
	for i := 0; i < lookups; i++ {
		db.Get([]byte(fmt.Sprintf("acct#%08d-absent", rng.IntN(keys))))
	}
	r.BlocksNoBloom = float64(db.Metrics().BlockReads-before.BlockReads) / lookups
	return r, nil
}
