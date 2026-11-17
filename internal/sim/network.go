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
	Sent, Dropped, Duplicated, Delivered uint64
}

// Network delivers messages between nodes with delays and faults.
type Network struct{}

// NewNetwork returns a network with servers 0..servers-1 and the given
// normal behaviour. deliver is called for every message that arrives.
func NewNetwork(w *World, servers int, base LinkFaults, deliver func(from, to NodeID, payload any)) *Network {
	panic("not implemented")
}

func (n *Network) Send(from, to NodeID, payload any) { panic("not implemented") }
func (n *Network) SetFaults(f LinkFaults)            { panic("not implemented") }
func (n *Network) Faults() LinkFaults                { panic("not implemented") }
func (n *Network) ResetFaults()                      { panic("not implemented") }
func (n *Network) Partition(groups ...[]NodeID)      { panic("not implemented") }
func (n *Network) Block(from, to NodeID)             { panic("not implemented") }
func (n *Network) Heal()                             { panic("not implemented") }
func (n *Network) Blocked(from, to NodeID) bool      { panic("not implemented") }
func (n *Network) Healed() bool                      { panic("not implemented") }
func (n *Network) Stats() NetStats                   { panic("not implemented") }
