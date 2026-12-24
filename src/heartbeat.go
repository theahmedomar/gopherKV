package main

import (
	"log"
	"time"
)

const quorumTimeout = time.Second

func (n *Node) sendHeartbeats() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.election.state != Leader {
		return
	}

	reached := 1
	for peerID := range n.Peers {
		if time.Since(n.lastContact[peerID]) < quorumTimeout {
			reached++
		}
	}
	if reached < n.quorum() {
		log.Printf("Leader %s lost quorum (reached %d/%d nodes). Stepping down.", n.ID, reached, len(n.Peers)+1)
		n.stepDown(n.election.currentTerm)
		return
	}

	for peerID := range n.Peers {
		if n.heartbeating[peerID] {
			continue
		}
		n.heartbeating[peerID] = true
		go func() {
			n.sendAppendEntries(peerID)
			n.mu.Lock()
			n.heartbeating[peerID] = false
			n.mu.Unlock()
		}()
	}
}

func (n *Node) runHeartbeatSender() {
	ticker := time.NewTicker(n.election.heartbeatTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopChan:
			return
		case <-ticker.C:
			n.sendHeartbeats()
		}
	}
}
