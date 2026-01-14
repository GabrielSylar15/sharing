package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

type Raft struct {
	id               int
	state            State
	peers            []*Raft
	electionTimeout  time.Duration
	heartbeatTimeout time.Duration
	currentTerm      int
	votedFor         int
	lastHeartbeat    time.Time
	mu               sync.Mutex
	network          *Network
	electionTimer    *time.Timer
	heartbeatTicker  *time.Ticker
}

func NewRaft(id int) *Raft {
	r := &Raft{
		id:               id,
		state:            Follower,
		electionTimeout:  time.Duration(150+rand.Intn(150)) * time.Millisecond,
		heartbeatTimeout: 50 * time.Millisecond,
		votedFor:         -1,
		lastHeartbeat:    time.Now(),
		currentTerm:      0,
	}
	r.resetElectionTimer()
	return r
}

func (r *Raft) appendEntries(term int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if term < r.currentTerm {
		return
	}
	r.state = Follower
	r.currentTerm = term
	r.lastHeartbeat = time.Now()
	r.resetElectionTimer()
}

func (r *Raft) sendHeartbeat() {
	r.heartbeatTicker = time.NewTicker(r.heartbeatTimeout)

	go func() {
		for range r.heartbeatTicker.C {
			r.mu.Lock()
			if r.state != Leader {
				r.heartbeatTicker.Stop()
				r.heartbeatTicker = nil
				r.mu.Unlock()
				return
			}
			term := r.currentTerm
			r.mu.Unlock()

			for _, peer := range r.peers {
				if peer.id != r.id {
					peer.network.SendAppendEntries(
						r.id,
						peer.id,
						func() {
							peer.appendEntries(term)
						})
				}
			}
		}
	}()
}

func (r *Raft) becomeCandidate() {
	r.mu.Lock()
	r.state = Candidate
	r.currentTerm++
	term := r.currentTerm
	r.votedFor = r.id
	r.resetElectionTimer()
	r.mu.Unlock()

	fmt.Printf("[Node %d] became Candidate (term %d)\n", r.id, term)
	r.startElection(term)
}

func (r *Raft) becomeLeader() {
	r.mu.Lock()
	if r.state == Leader {
		r.mu.Unlock()
		return
	}
	r.state = Leader
	r.mu.Unlock()

	fmt.Printf("[Node %d] became Leader (term %d)\n", r.id, r.currentTerm)
	r.startHeartbeat()
}
func (r *Raft) requestVote(term, candidateId int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if term < r.currentTerm {
		return false
	}

	if term > r.currentTerm {
		r.currentTerm = term
		r.votedFor = -1
		r.state = Follower
	}

	if r.votedFor == -1 || r.votedFor == candidateId {
		r.votedFor = candidateId
		r.resetElectionTimer()
		return true
	}

	return false
}

func (r *Raft) resetElectionTimer() {
	if r.electionTimer == nil {
		r.electionTimer = time.NewTimer(r.randomElectionTimeout())
		return
	}

	if !r.electionTimer.Stop() {
		select {
		case <-r.electionTimer.C:
		default:
		}
	}
	r.electionTimer.Reset(r.randomElectionTimeout())
}

func (r *Raft) randomElectionTimeout() time.Duration {
	return time.Duration(150+rand.Intn(150)) * time.Millisecond
}

func (r *Raft) startElection(term int) {
	votes := 1

	for _, peer := range r.peers {
		if peer.id == r.id {
			continue
		}

		if peer.network.SendRequestVote(
			r.id,
			peer.id,
			func() bool {
				return peer.requestVote(term, r.id)
			},
		) {
			votes++
		}
	}

	shouldBeLeader := false

	r.mu.Lock()
	if r.state == Candidate && votes > len(r.peers)/2 {
		shouldBeLeader = true
	}
	r.mu.Unlock()

	if shouldBeLeader {
		r.becomeLeader()
	}
}

func (r *Raft) startHeartbeat() {
	if r.heartbeatTicker != nil {
		return
	}

	r.heartbeatTicker = time.NewTicker(50 * time.Millisecond)

	go func() {
		for range r.heartbeatTicker.C {
			r.mu.Lock()
			if r.state != Leader {
				r.heartbeatTicker.Stop()
				r.heartbeatTicker = nil
				r.mu.Unlock()
				return
			}
			term := r.currentTerm
			r.mu.Unlock()

			for _, peer := range r.peers {
				if peer.id != r.id {
					peer.network.SendAppendEntries(
						r.id,
						peer.id,
						func() {
							peer.appendEntries(term)
						},
					)
				}
			}
		}
	}()
}

func (r *Raft) Run() {
	go func() {
		for {
			r.mu.Lock()
			timer := r.electionTimer
			r.mu.Unlock()

			<-timer.C

			r.mu.Lock()
			if r.state != Leader {
				r.mu.Unlock()
				r.becomeCandidate()
			} else {
				r.mu.Unlock()
			}

			r.mu.Lock()
			r.resetElectionTimer()
			r.mu.Unlock()
		}
	}()
}

func MakeClusterWithNetwork(n int, network *Network) []*Raft {
	rafts := make([]*Raft, n)
	for i := 0; i < n; i++ {
		rafts[i] = NewRaft(i)
		rafts[i].network = network
	}
	for _, r := range rafts {
		r.peers = rafts
		r.Run()
	}
	return rafts
}

func FindLeader(cluster []*Raft, network *Network) int {
	for _, r := range cluster {
		if !network.IsAlive(r.id) {
			continue
		}
		r.mu.Lock()
		if r.state == Leader {
			id := r.id
			r.mu.Unlock()
			return id
		}
		r.mu.Unlock()
	}
	return -1
}
