package raft

import (
	"sync"
	"time"
)

type Network struct {
	mu       sync.Mutex
	enabled  map[int]bool
	delay    time.Duration
	dropRate float64
}

func NewNetwork(n int) *Network {
	enabled := make(map[int]bool)
	for i := 0; i < n; i++ {
		enabled[i] = true
	}
	return &Network{
		enabled:  enabled,
		dropRate: 0.0, delay: 0 * time.Millisecond,
	}
}

func (n *Network) SendAppendEntries(from, to int, f func()) {
	n.mu.Lock()
	delay := n.delay
	n.mu.Unlock()
	if !n.canSend(from, to) {
		return
	}
	time.Sleep(delay)
	f()
}

func (n *Network) canSend(from, to int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.enabled[from] && n.enabled[to]
}

func (n *Network) DisableNode(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.enabled[id] = false
}

func (n *Network) IsAlive(id int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.enabled[id]
}

func (n *Network) SendRequestVote(from, to int, f func() bool) bool {
	n.mu.Lock()
	delay := n.delay
	n.mu.Unlock()
	if !n.canSend(from, to) {
		return false
	}
	time.Sleep(delay)
	return f()
}
