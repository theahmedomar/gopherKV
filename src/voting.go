package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"
)

type VoteRequest struct {
	Term         int64  `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex int64  `json:"last_log_index"`
	LastLogTerm  int64  `json:"last_log_term"`
}

type VoteResponse struct {
	Term        int64  `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
	VoterID     string `json:"voter_id"`
}

func (n *Node) requestVotes() {
	n.mu.RLock()
	if n.election.state != Candidate {
		n.mu.RUnlock()
		return
	}

	var lastLogIndex int64 = -1
	var lastLogTerm int64 = -1
	if len(n.log) > 0 {
		lastLogIndex = n.log[len(n.log)-1].Index
		lastLogTerm = n.log[len(n.log)-1].Term
	}

	voteRequest := VoteRequest{
		Term:         n.election.currentTerm,
		CandidateID:  n.ID,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}
	n.mu.RUnlock()

	log.Printf("Node %s: Requesting votes for term %d", n.ID, voteRequest.Term)

	// Send vote requests to peers using their addresses
	for peerID, peerAddr := range n.Peers {
		go func(nodeID, addr string) {
			response, err := n.sendVoteRequest(addr, voteRequest)
			if err != nil {
				log.Printf("Failed to get vote from %s (%s): %v", nodeID, addr, err)
				return
			}

			n.handleVoteResponse(response)
		}(peerID, peerAddr)
	}
}

func (n *Node) sendVoteRequest(peerAddr string, request VoteRequest) (*VoteResponse, error) {
	client := &http.Client{Timeout: 5 * time.Second}

	jsonData, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}

	url := fmt.Sprintf("http://%s/vote", peerAddr)
	resp, err := client.Post(url, "application/json", bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var voteResponse VoteResponse
	if err := json.NewDecoder(resp.Body).Decode(&voteResponse); err != nil {
		return nil, err
	}

	return &voteResponse, nil
}

func (n *Node) handleVoteResponse(response *VoteResponse) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if response.Term < n.election.currentTerm {
		return
	}

	// If we receive a response with higher term, step down
	if response.Term > n.election.currentTerm {
		log.Printf("Node %s: Received higher term %d, stepping down", n.ID, response.Term)
		n.stepDown(response.Term)
		return
	}

	// Only process if we're still a candidate in the same term
	if n.election.state != Candidate || response.Term != n.election.currentTerm {
		return
	}

	// Record the vote
	if response.VoteGranted {
		n.election.votes[response.VoterID] = true
		log.Printf("Node %s: Received vote from %s (total: %d)",
			n.ID, response.VoterID, len(n.election.votes))
	}

	// Check if we have majority
	totalNodes := len(n.Peers) + 1 // +1 for ourselves
	majority := totalNodes/2 + 1

	if len(n.election.votes) >= majority {
		log.Printf("Node %s: Won election with %d votes (needed %d)",
			n.ID, len(n.election.votes), majority)
		n.becomeLeader()
	}
}
