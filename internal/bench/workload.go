package bench

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/jsm05/quorum/client"
)

// Workload is one of EVAL 5.2's workloads bound to a cluster: a session
// and a random stream per worker.
type Workload struct {
	Name     string
	cl       *client.Client
	sessions []*client.Session
	rngs     []*rand.Rand
	keys     int
	pad      string
	fresh    atomic.Uint64
}

// ItemSize is the size of preloaded and inserted items (DynamoDB's write
// unit, EVAL 5.2).
const ItemSize = 1024

func key(i int) string { return fmt.Sprintf("acct#%07d", i) }

// NewWorkload opens one session per worker. keys is the preloaded key
// count W1 and W2 pick from uniformly.
func NewWorkload(ctx context.Context, name string, cl *client.Client, workers, keys int, seed uint64) (*Workload, error) {
	w := &Workload{Name: name, cl: cl, keys: keys, pad: strings.Repeat("x", ItemSize-40)}
	for i := 0; i < workers; i++ {
		s, err := cl.NewSession(ctx)
		if err != nil {
			return nil, err
		}
		w.sessions = append(w.sessions, s)
		w.rngs = append(w.rngs, rand.New(rand.NewPCG(seed, uint64(i))))
	}
	return w, nil
}

var debit = &client.Cond{Cmp: &client.CmpCond{Attr: "balance", Op: ">=", Value: client.N(1)}}

// Op returns the operation for worker i. Writes that come back with an
// unknown outcome reopen that worker's session.
func (w *Workload) Op() Op {
	return func(ctx context.Context, i int) error {
		rng := w.rngs[i]
		var err error
		switch w.Name {
		case "W1":
			err = w.debit(ctx, i, rng)
		case "W2":
			if rng.IntN(2) == 0 {
				SetClass(ctx, "read")
				_, _, err = w.cl.Get(ctx, key(rng.IntN(w.keys)))
			} else {
				SetClass(ctx, "write")
				err = w.debit(ctx, i, rng)
			}
		case "W3":
			k := fmt.Sprintf("new#%d-%d", i, w.fresh.Add(1))
			err = w.session(ctx, i).Put(ctx, k, w.item(), &client.Cond{NotExists: "balance"})
		default:
			return fmt.Errorf("unknown workload %q", w.Name)
		}
		if errors.Is(err, client.ErrConditionFailed) {
			return nil // an answer, not a failure
		}
		if err != nil && !errors.Is(err, client.ErrDeadline) {
			w.sessions[i] = nil
		}
		return err
	}
}

func (w *Workload) session(ctx context.Context, i int) *client.Session {
	for w.sessions[i] == nil {
		if s, err := w.cl.NewSession(ctx); err == nil {
			w.sessions[i] = s
		}
	}
	return w.sessions[i]
}

func (w *Workload) debit(ctx context.Context, i int, rng *rand.Rand) error {
	_, err := w.session(ctx, i).Update(ctx, key(rng.IntN(w.keys)),
		client.Update{Add: map[string]client.AttrValue{"balance": client.N(-1)}}, debit)
	return err
}

func (w *Workload) item() client.Item {
	return client.Item{"balance": client.N(1_000_000), "pad": client.S(w.pad)}
}

// Preload writes keys items of ItemSize bytes with a large balance, from
// parallel sessions.
func Preload(ctx context.Context, cl *client.Client, keys, parallel int) error {
	w := &Workload{pad: strings.Repeat("x", ItemSize-40)}
	var next atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, parallel)
	for p := 0; p < parallel; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := cl.NewSession(ctx)
			if err != nil {
				errs <- err
				return
			}
			for {
				i := int(next.Add(1) - 1)
				if i >= keys {
					return
				}
				for {
					err := s.Put(ctx, key(i), w.item(), nil)
					if err == nil {
						break
					}
					if s, err = cl.NewSession(ctx); err != nil {
						errs <- err
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	return <-errs
}
