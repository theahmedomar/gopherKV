package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"gopherKV/raft"
)

const (
	votePath      = "/vote"
	appendPath    = "/append-entries"
	voteTimeout   = 5 * time.Second
	appendTimeout = 2 * time.Second
)

// send posts a request to a peer and feeds the reply back into Raft.
func (n *Node) send(m raft.Message) {
	reply := raft.Message{From: m.To, To: m.From}
	var err error
	if m.VoteRequest != nil {
		reply.VoteResponse = &raft.VoteResponse{}
		err = post(n.Peers[m.To], votePath, voteTimeout, m.VoteRequest, reply.VoteResponse)
	} else {
		reply.AppendResponse = &raft.AppendResponse{}
		err = post(n.Peers[m.To], appendPath, appendTimeout, m.AppendRequest, reply.AppendResponse)
	}
	if err == nil {
		_, err = n.step(reply)
	}
	if err != nil && m.VoteRequest != nil {
		log.Printf("Node %s: no vote from %s: %v", n.ID, m.To, err)
	}
}

func post(addr, path string, timeout time.Duration, request, response interface{}) error {
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: timeout}
	resp, err := client.Post("http://"+addr+path, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(response)
}

func (n *Node) voteHandler(w http.ResponseWriter, r *http.Request) {
	var request raft.VoteRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "Invalid vote request format", http.StatusBadRequest)
		return
	}
	reply, err := n.step(raft.Message{From: request.CandidateID, To: n.ID, VoteRequest: &request})
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, reply.VoteResponse)
}

func (n *Node) appendEntriesHandler(w http.ResponseWriter, r *http.Request) {
	var request raft.AppendRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "Invalid append entries format", http.StatusBadRequest)
		return
	}
	reply, err := n.step(raft.Message{From: request.LeaderID, To: n.ID, AppendRequest: &request})
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, reply.AppendResponse)
}
