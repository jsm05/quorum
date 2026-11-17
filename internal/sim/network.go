package sim

import "time"

// NodeID names a process on the network. Servers are 0..n-1. Clients have
// larger ids.
type NodeID int

// LinkFaults sets how badly the network behaves on every link.
type LinkFaults struct {
	MinDelay, MaxDelay time.Duration
	Drop               float64 // chance a message is lost
	Dup                float64 // chance a message is delivered twice
}

// NetStats counts what happened to messages.
type NetStats struct {
	Sent       uint64 `json:"sent"`
	Dropped    uint64 `json:"dropped"`
	Duplicated uint64 `json:"duplicated"`
	Delivered  uint64 `json:"delivered"`
}

// Network delivers messages between nodes with delays and faults.
//
// Every message gets its own random delay, so messages on one link can
// overtake each other. Partitions only apply between servers: clients can
// always reach every server, except for random drops. A message is checked
// against partitions twice, when sent and when it arrives, so a partition
// that starts while a message is in flight drops it.
type Network struct {
	w       *World
	rng     *rand64
	servers int
	base    LinkFaults
	cur     LinkFaults
	blocked [][]bool // blocked[from][to], servers only
	deliver func(from, to NodeID, payload any)
	stats   NetStats

	// Filter, if set, sees every message at send time and drops it by
	// returning false. Scripted tests use it to lose one specific reply.
	Filter func(from, to NodeID, payload any) bool
}

// NewNetwork returns a network with servers 0..servers-1 and the given
// normal behaviour. deliver is called for every message that arrives.
func NewNetwork(w *World, servers int, base LinkFaults, deliver func(from, to NodeID, payload any)) *Network {
	blocked := make([][]bool, servers)
	for i := range blocked {
		blocked[i] = make([]bool, servers)
	}
	return &Network{
		w:       w,
		rng:     &rand64{w.Rand(StreamNetwork)},
		servers: servers,
		base:    base,
		cur:     base,
		blocked: blocked,
		deliver: deliver,
	}
}

// Send puts a message on the network.
func (n *Network) Send(from, to NodeID, payload any) {
	n.stats.Sent++
	if n.Filter != nil && !n.Filter(from, to, payload) {
		n.stats.Dropped++
		return
	}
	if n.Blocked(from, to) || n.rng.chance(n.cur.Drop) {
		n.stats.Dropped++
		return
	}
	copies := 1
	if n.rng.chance(n.cur.Dup) {
		copies = 2
		n.stats.Duplicated++
	}
	for i := 0; i < copies; i++ {
		delay := n.rng.between(n.cur.MinDelay, n.cur.MaxDelay)
		n.w.After(delay, "deliver", int(from), int(to), func() {
			if n.Blocked(from, to) {
				n.stats.Dropped++
				return
			}
			n.stats.Delivered++
			n.deliver(from, to, payload)
		})
	}
}

// SetFaults changes how every link behaves from now on.
func (n *Network) SetFaults(f LinkFaults) { n.cur = f }

// Faults returns the current link behaviour.
func (n *Network) Faults() LinkFaults { return n.cur }

// Base returns the normal link behaviour given to NewNetwork.
func (n *Network) Base() LinkFaults { return n.base }

// ResetFaults goes back to the normal behaviour given to NewNetwork.
func (n *Network) ResetFaults() { n.cur = n.base }

// Partition splits the servers into groups that cannot talk to each other.
// It replaces any earlier partition. A server not listed in any group ends
// up alone.
func (n *Network) Partition(groups ...[]NodeID) {
	group := make([]int, n.servers)
	for i := range group {
		group[i] = -1 - i // unlisted servers each get their own group
	}
	for g, members := range groups {
		for _, id := range members {
			group[id] = g
		}
	}
	for a := 0; a < n.servers; a++ {
		for b := 0; b < n.servers; b++ {
			n.blocked[a][b] = group[a] != group[b]
		}
	}
}

// Block cuts the link from one server to another, in that direction only.
func (n *Network) Block(from, to NodeID) {
	if n.isServer(from) && n.isServer(to) {
		n.blocked[from][to] = true
	}
}

// Heal removes every partition and block.
func (n *Network) Heal() {
	for a := range n.blocked {
		for b := range n.blocked[a] {
			n.blocked[a][b] = false
		}
	}
}

// Blocked reports whether messages from one node to another are cut.
func (n *Network) Blocked(from, to NodeID) bool {
	return n.isServer(from) && n.isServer(to) && n.blocked[from][to]
}

// Healed reports whether no link is cut.
func (n *Network) Healed() bool {
	for a := range n.blocked {
		for b := range n.blocked[a] {
			if n.blocked[a][b] {
				return false
			}
		}
	}
	return true
}

// Stats returns message counts so far.
func (n *Network) Stats() NetStats { return n.stats }

func (n *Network) isServer(id NodeID) bool { return id >= 0 && int(id) < n.servers }
