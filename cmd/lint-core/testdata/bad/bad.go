// Package bad breaks every lint-core rule once. It lives under testdata so
// the Go tool never builds it.
package bad

import (
	"math/rand/v2"
	"os"
	"sync"
	"time"
)

var mu sync.Mutex

func Broken() {
	go func() {}()
	_ = time.Now()
	_ = rand.IntN(10)
	_ = rand.New(rand.NewPCG(1, 2)) // allowed: seeded
	_ = time.Duration(5)            // allowed: not the clock
	_, _ = os.Getwd()
}
