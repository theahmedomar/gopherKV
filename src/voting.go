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

	lastLogIndex, lastLogTerm := n.lastLog()
	voteRequest := VoteRequest{
		Term:         n.election.currentTerm,
		CandidateID:  n.ID,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}
	n.mu.RUnlock()

	log.Printf("Node %s: Requesting votes for term %d", n.ID, voteRequest.Term)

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

	if response.Term > n.election.currentTerm {
		log.Printf("Node %s: Received higher term %d, stepping down", n.ID, response.Term)
		n.stepDown(response.Term)
		return
	}

	if n.election.state != Candidate || response.Term != n.election.currentTerm {
		return
	}

	if response.VoteGranted {
		n.election.votes[response.VoterID] = true
		log.Printf("Node %s: Received vote from %s (total: %d)",
			n.ID, response.VoterID, len(n.election.votes))
	}

	majority := n.quorum()

	if len(n.election.votes) >= majority {
		log.Printf("Node %s: Won election with %d votes (needed %d)",
			n.ID, len(n.election.votes), majority)
		n.becomeLeader()
	}
}
