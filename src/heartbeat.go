package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"
)

type HeartbeatMessage struct {
	Term         int64  `json:"term"`
	LeaderID     string `json:"leader_id"`
	LeaderCommit int64  `json:"leader_commit"`
}

func (n *Node) sendHeartbeats() {
	n.mu.RLock()
	if n.election.state != Leader {
		n.mu.RUnlock()
		return
	}

	currentTerm := n.election.currentTerm
	leaderID := n.ID
	peers := n.Peers
	leaderCommit := n.commitIndex
	n.mu.RUnlock()

	totalNodes := len(peers) + 1
	quorum := (totalNodes / 2) + 1
	results := make(chan bool, len(peers))

	heartbeat := HeartbeatMessage{
		Term:         currentTerm,
		LeaderID:     leaderID,
		LeaderCommit: leaderCommit,
	}

	// Send to each peer using their address
	for peerID, peerAddr := range peers {
		go func(nodeID, addr string) {
			err := n.sendHeartbeatToPeer(addr, heartbeat)
			if err != nil {
				log.Printf("Failed to send heartbeat to %s (%s): %v", nodeID, addr, err)
				results <- false
			} else {
				results <- true
			}
		}(peerID, peerAddr)
	}

	successCount := 1
	for i := 0; i < len(peers); i++ {
		if <-results {
			successCount++
		}
	}

	if successCount < quorum {
		log.Printf("Leader %s lost quorum (reached %d/%d nodes). Stepping down.", leaderID, successCount, totalNodes)
		n.mu.Lock()
		n.stepDown(currentTerm)
		n.mu.Unlock()
	}
}

func (n *Node) sendHeartbeatToPeer(peerAddr string, heartbeat HeartbeatMessage) error {
	client := &http.Client{Timeout: 2 * time.Second}

	jsonData, err := json.Marshal(heartbeat)
	if err != nil {
		return err
	}

	url := fmt.Sprintf("http://%s/heartbeat", peerAddr)
	resp, err := client.Post(url, "application/json", bytes.NewBuffer(jsonData))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	var response HeartbeatResponse
	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return err
	}

	if !response.Success {
		return fmt.Errorf("heartbeat rejected")
	}

	if response.Term > heartbeat.Term {
		return fmt.Errorf("higher term detected: %d", response.Term)
	}

	return nil
}

func (n *Node) runHeartbeatSender() {
	ticker := time.NewTicker(n.election.heartbeatTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopChan:
			return

		case <-ticker.C:
			n.mu.RLock()
			isLeader := n.election.state == Leader
			n.mu.RUnlock()

			if isLeader {
				n.sendHeartbeats()
			}
		}
	}
}
