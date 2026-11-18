// Package harness runs the checker's workload against a real cluster
// through the client library: the glue shared by the end-to-end test and
// the real-process chaos runner. It is not part of the oracle: the model
// and Porcupine live in internal/check and share no code with this.
package harness

import (
	"context"
	"errors"

	"github.com/jsm05/quorum/client"
	"github.com/jsm05/quorum/internal/check"
)

// ErrUnknown means the operation's outcome is unknown: the history must
// record it as possibly applied.
var ErrUnknown = errors.New("harness: outcome unknown")

// Do runs one checker operation on the item's single integer attribute
// "v" (TEST_SPEC section 4), the same mapping the simulator uses. Reads
// need no session. Any error other than a definite answer is ErrUnknown,
// and then the session must not be used again.
func Do(ctx context.Context, c *client.Client, s *client.Session, in check.Input) (check.Output, error) {
	v := func(n int64) client.Item { return client.Item{"v": client.N(n)} }
	cmp := func(op string, n int64) *client.Cond {
		return &client.Cond{Cmp: &client.CmpCond{Attr: "v", Op: op, Value: client.N(n)}}
	}
	var err error
	switch in.Kind {
	case check.OpGet:
		item, found, err := c.Get(ctx, in.Key)
		if err != nil {
			return check.Output{}, ErrUnknown
		}
		if !found {
			return check.Output{}, nil
		}
		n, err := num(item)
		if err != nil {
			return check.Output{}, err
		}
		return check.Output{Found: true, Value: n}, nil
	case check.OpPut:
		err = s.Put(ctx, in.Key, v(in.Value), nil)
	case check.OpPutIfAbsent:
		err = s.Put(ctx, in.Key, v(in.Value), &client.Cond{NotExists: "v"})
	case check.OpCas:
		_, err = s.Update(ctx, in.Key, client.Update{Set: map[string]client.AttrValue{"v": client.N(in.Value)}}, cmp("=", in.Old))
	case check.OpDebit, check.OpCredit:
		delta, cond := in.Value, (*client.Cond)(nil)
		if in.Kind == check.OpDebit {
			delta, cond = -in.Value, cmp(">=", in.Value)
		}
		item, err := s.Update(ctx, in.Key, client.Update{Add: map[string]client.AttrValue{"v": client.N(delta)}}, cond)
		if errors.Is(err, client.ErrConditionFailed) {
			return check.Output{}, nil
		}
		if err != nil {
			return check.Output{}, ErrUnknown
		}
		n, err := num(item)
		if err != nil {
			return check.Output{}, err
		}
		return check.Output{OK: true, Value: n}, nil
	case check.OpDelete:
		err = s.Delete(ctx, in.Key, nil)
	case check.OpDeleteIfExists:
		err = s.Delete(ctx, in.Key, &client.Cond{Exists: "v"})
	}
	switch {
	case err == nil:
		return check.Output{OK: true}, nil
	case errors.Is(err, client.ErrConditionFailed):
		return check.Output{}, nil
	}
	return check.Output{}, ErrUnknown
}

func num(it client.Item) (int64, error) {
	v, err := it["v"].ToKV()
	if err != nil {
		return 0, err
	}
	return v.N, nil
}
