package main

import (
	"log"
	"math/rand"
	"time"
)

type ElectionState struct {
	currentTerm   int64
	votedFor      string
	state         NodeState
	leaderID      string
	lastHeartbeat time.Time

	electionTimeout  time.Duration
	heartbeatTimeout time.Duration

	votes map[string]bool
}

func newElectionState() *ElectionState {
	return &ElectionState{
		currentTerm:      0,
		votedFor:         "",
		state:            Follower,
		leaderID:         "",
		lastHeartbeat:    time.Now(),
		electionTimeout:  time.Duration(150+rand.Intn(150)) * time.Millisecond,
		heartbeatTimeout: 50 * time.Millisecond,
		votes:            make(map[string]bool),
	}
}

func (n *Node) runElectionLoop() {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopChan:
			return

		case <-n.heartbeatChan:
			n.mu.Lock()
			n.election.lastHeartbeat = time.Now()
			n.mu.Unlock()

		case <-ticker.C:
			n.checkElectionTimeout()
		}
	}
}

func (n *Node) checkElectionTimeout() {
	n.mu.RLock()
	state := n.election.state
	lastHeartbeat := n.election.lastHeartbeat
	electionTimeout := n.election.electionTimeout
	n.mu.RUnlock()

	if state == Leader {
		return
	}

	if time.Since(lastHeartbeat) > electionTimeout {
		log.Printf("Node %s: Election timeout (%v), starting election", n.ID, electionTimeout)
		n.startElection()
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	n.election.currentTerm++
	n.election.state = Candidate
	n.election.votedFor = n.ID
	n.election.votes = make(map[string]bool)
	n.election.votes[n.ID] = true
	n.persist(n.voteRecord())

	log.Printf("Node %s: Started election for term %d", n.ID, n.election.currentTerm)

	n.election.electionTimeout = time.Duration(150+rand.Intn(150)) * time.Millisecond
	n.election.lastHeartbeat = time.Now()
	n.mu.Unlock()

	go n.requestVotes()
}
