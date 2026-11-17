package check

import (
	"errors"
	"testing"
)

// TestRecorder is T1.7: the recorder keeps timestamps strictly increasing,
// rejects misuse, and turns abandoned writes into unknown outcomes.
func TestRecorder(t *testing.T) {
	t.Run("timestamps strictly increase in call order", func(t *testing.T) {
		r := NewRecorder()
		a := r.Invoke(0, put("x", 1))
		b := r.Invoke(1, get("x"))
		mustNil(t, r.Complete(b, oNotFound))
		mustNil(t, r.Complete(a, oOK))

		hist, err := r.History()
		mustNil(t, err)
		if len(hist) != 2 {
			t.Fatalf("got %d ops, want 2", len(hist))
		}
		// Invoke a, invoke b, complete b, complete a: 4 distinct, ordered stamps.
		pa, pb := hist[0], hist[1]
		if !(pa.Call < pb.Call && pb.Call < pb.Return && pb.Return < pa.Return) {
			t.Fatalf("timestamps out of order: a=[%d,%d] b=[%d,%d]", pa.Call, pa.Return, pb.Call, pb.Return)
		}
	})

	t.Run("history is sorted by call time", func(t *testing.T) {
		r := NewRecorder()
		ids := []OpID{r.Invoke(0, put("x", 1)), r.Invoke(1, put("x", 2)), r.Invoke(2, put("x", 3))}
		for i := len(ids) - 1; i >= 0; i-- {
			mustNil(t, r.Complete(ids[i], oOK))
		}
		hist, err := r.History()
		mustNil(t, err)
		for i := 1; i < len(hist); i++ {
			if hist[i-1].Call >= hist[i].Call {
				t.Fatalf("not sorted by call: %d then %d", hist[i-1].Call, hist[i].Call)
			}
		}
	})

	t.Run("double completion is rejected", func(t *testing.T) {
		r := NewRecorder()
		id := r.Invoke(0, put("x", 1))
		mustNil(t, r.Complete(id, oOK))
		if err := r.Complete(id, oOK); !errors.Is(err, ErrAlreadyEnded) {
			t.Fatalf("second Complete: err = %v, want ErrAlreadyEnded", err)
		}
		if err := r.Abandon(id); !errors.Is(err, ErrAlreadyEnded) {
			t.Fatalf("Abandon after Complete: err = %v, want ErrAlreadyEnded", err)
		}
	})

	t.Run("complete after abandon is rejected", func(t *testing.T) {
		r := NewRecorder()
		id := r.Invoke(0, put("x", 1))
		mustNil(t, r.Abandon(id))
		if err := r.Complete(id, oOK); !errors.Is(err, ErrAlreadyEnded) {
			t.Fatalf("Complete after Abandon: err = %v, want ErrAlreadyEnded", err)
		}
	})

	t.Run("unknown id is rejected", func(t *testing.T) {
		r := NewRecorder()
		if err := r.Complete(OpID(42), oOK); !errors.Is(err, ErrUnknownOp) {
			t.Fatalf("err = %v, want ErrUnknownOp", err)
		}
		if err := r.Abandon(OpID(-1)); !errors.Is(err, ErrUnknownOp) {
			t.Fatalf("err = %v, want ErrUnknownOp", err)
		}
	})

	t.Run("complete with an unknown output is rejected", func(t *testing.T) {
		r := NewRecorder()
		id := r.Invoke(0, put("x", 1))
		if err := r.Complete(id, oUnknown); !errors.Is(err, ErrUnknownInvalid) {
			t.Fatalf("err = %v, want ErrUnknownInvalid", err)
		}
	})

	t.Run("abandoned and pending writes become unknown at the end", func(t *testing.T) {
		r := NewRecorder()
		abandoned := r.Invoke(0, put("x", 1))
		r.Invoke(1, put("x", 2)) // never ended
		done := r.Invoke(2, get("x"))
		mustNil(t, r.Abandon(abandoned))
		mustNil(t, r.Complete(done, oNotFound))

		hist, err := r.History()
		mustNil(t, err)
		if len(hist) != 3 {
			t.Fatalf("got %d ops, want 3", len(hist))
		}
		var last int64
		for _, op := range hist {
			if op.Input.Kind == OpGet && op.Return > last {
				last = op.Return
			}
		}
		for _, op := range hist {
			if op.Input.Kind != OpPut {
				continue
			}
			if !op.Output.Unknown {
				t.Fatalf("%s: output not unknown", op.Input)
			}
			if op.Return <= last {
				t.Fatalf("%s: return %d is not after every definite op (%d)", op.Input, op.Return, last)
			}
		}
	})

	t.Run("abandoned and pending reads are dropped", func(t *testing.T) {
		r := NewRecorder()
		g1 := r.Invoke(0, get("x"))
		r.Invoke(1, get("x")) // never ended
		w := r.Invoke(2, put("x", 1))
		mustNil(t, r.Abandon(g1))
		mustNil(t, r.Complete(w, oOK))

		hist, err := r.History()
		mustNil(t, err)
		if len(hist) != 1 || hist[0].Input.Kind != OpPut {
			t.Fatalf("got %+v, want only the put", hist)
		}
	})

	t.Run("history can only be taken once", func(t *testing.T) {
		r := NewRecorder()
		_, err := r.History()
		mustNil(t, err)
		if _, err := r.History(); !errors.Is(err, ErrHistoryClosed) {
			t.Fatalf("err = %v, want ErrHistoryClosed", err)
		}
	})
}

func mustNil(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
