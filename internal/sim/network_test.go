package sim

import (
	"testing"
	"time"
)

type delivery struct {
	from, to NodeID
	at       time.Duration
	payload  any
}

func newTestNet(servers int, f LinkFaults) (*World, *Network, *[]delivery) {
	w := NewWorld(1)
	var got []delivery
	n := NewNetwork(w, servers, f, func(from, to NodeID, p any) {
		got = append(got, delivery{from, to, w.Now(), p})
	})
	return w, n, &got
}

func drain(w *World) {
	for w.Step() {
	}
}

var calm = LinkFaults{MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond}

// TestNetwork is T2.5.
func TestNetwork(t *testing.T) {
	t.Run("delay stays within bounds", func(t *testing.T) {
		w, n, got := newTestNet(3, calm)
		for i := 0; i < 1000; i++ {
			n.Send(0, 1, i)
		}
		drain(w)
		if len(*got) != 1000 {
			t.Fatalf("delivered %d, want 1000", len(*got))
		}
		reordered := false
		for i, d := range *got {
			if d.at < calm.MinDelay || d.at > calm.MaxDelay {
				t.Fatalf("delay %s outside [%s, %s]", d.at, calm.MinDelay, calm.MaxDelay)
			}
			if i > 0 && d.payload.(int) < (*got)[i-1].payload.(int) {
				reordered = true
			}
		}
		if !reordered {
			t.Fatal("random delays never reordered messages")
		}
	})

	t.Run("partition blocks both ways and heal restores", func(t *testing.T) {
		w, n, got := newTestNet(3, calm)
		n.Partition([]NodeID{0}, []NodeID{1, 2})
		n.Send(0, 1, "a")
		n.Send(1, 0, "b")
		n.Send(1, 2, "c") // same side
		drain(w)
		if len(*got) != 1 || (*got)[0].payload != "c" {
			t.Fatalf("delivered %v, want only c", *got)
		}
		if n.Healed() {
			t.Fatal("Healed true during a partition")
		}
		n.Heal()
		n.Send(0, 1, "d")
		drain(w)
		if len(*got) != 2 || !n.Healed() {
			t.Fatalf("after heal delivered %v", *got)
		}
	})

	t.Run("one-way block", func(t *testing.T) {
		w, n, got := newTestNet(3, calm)
		n.Block(0, 1)
		n.Send(0, 1, "lost")
		n.Send(1, 0, "kept")
		drain(w)
		if len(*got) != 1 || (*got)[0].payload != "kept" {
			t.Fatalf("delivered %v, want only kept", *got)
		}
	})

	t.Run("message in flight when a partition starts is lost", func(t *testing.T) {
		w, n, got := newTestNet(3, LinkFaults{MinDelay: 10 * time.Millisecond, MaxDelay: 10 * time.Millisecond})
		n.Send(0, 1, "x")
		w.After(5*time.Millisecond, "nemesis", 0, 0, func() { n.Partition([]NodeID{0}, []NodeID{1, 2}) })
		drain(w)
		if len(*got) != 0 {
			t.Fatalf("delivered %v across a partition", *got)
		}
	})

	t.Run("partitions do not touch client links", func(t *testing.T) {
		w, n, got := newTestNet(3, calm)
		n.Partition([]NodeID{0}, []NodeID{1, 2})
		n.Send(100, 0, "req") // client 100 to an isolated server
		n.Send(0, 100, "resp")
		drain(w)
		if len(*got) != 2 {
			t.Fatalf("delivered %d client messages, want 2", len(*got))
		}
	})

	t.Run("duplication delivers twice", func(t *testing.T) {
		w, n, got := newTestNet(2, LinkFaults{MinDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond, Dup: 1})
		n.Send(0, 1, "x")
		drain(w)
		if len(*got) != 2 || n.Stats().Duplicated != 1 {
			t.Fatalf("delivered %d, duplicated %d; want 2, 1", len(*got), n.Stats().Duplicated)
		}
	})

	t.Run("drop rate is close to the setting", func(t *testing.T) {
		w, n, got := newTestNet(2, LinkFaults{MinDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond, Drop: 0.2})
		for i := 0; i < 10_000; i++ {
			n.Send(0, 1, i)
		}
		drain(w)
		rate := 1 - float64(len(*got))/10_000
		if rate < 0.18 || rate > 0.22 {
			t.Fatalf("drop rate %.3f, want about 0.2", rate)
		}
		if st := n.Stats(); st.Sent != 10_000 || st.Dropped+st.Delivered != 10_000 {
			t.Fatalf("stats do not add up: %+v", st)
		}
	})

	t.Run("set and reset faults", func(t *testing.T) {
		_, n, _ := newTestNet(2, calm)
		n.SetFaults(LinkFaults{MinDelay: time.Second, MaxDelay: 2 * time.Second, Drop: 0.5})
		if n.Faults().Drop != 0.5 {
			t.Fatal("SetFaults did not apply")
		}
		n.ResetFaults()
		if n.Faults() != calm {
			t.Fatalf("ResetFaults gave %+v, want %+v", n.Faults(), calm)
		}
	})
}
