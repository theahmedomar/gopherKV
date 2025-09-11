package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/mux"
)

type kvStore struct {
	data map[string]interface{}
	mu   sync.RWMutex
}

type APIResponse struct {
	Message string      `json:"message,omitempty"`
	Data    interface{} `json:"data,omitempty"`
}

type NodeStatus struct {
	ID            string    `json:"id"`
	State         string    `json:"state"`
	Term          int64     `json:"term"`
	LeaderID      string    `json:"leader_id"`
	VotedFor      string    `json:"voted_for"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
}

func getHandler(n *Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := mux.Vars(r)["key"]

		n.store.mu.RLock()
		defer n.store.mu.RUnlock()
		val, ok := n.store.data[key]
		if !ok {
			writeJSON(w, http.StatusNotFound, APIResponse{Message: "no such key"})
			return
		}

		data := map[string]interface{}{
			"key":   key,
			"value": val,
		}

		writeJSON(w, http.StatusOK, APIResponse{Message: "success", Data: data})
	}
}

func putHandler(node *Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		key := vars["key"]

		var requestBody struct {
			Value interface{} `json:"value"`
		}

		decoder := json.NewDecoder(r.Body)
		if err := decoder.Decode(&requestBody); err != nil {
			http.Error(w, "Error reading or parsing request body", http.StatusBadRequest)
			return
		}
		value := requestBody.Value

		if err := node.appendAndReplicate("PUT", key, value); err != nil {
			http.Error(w, fmt.Sprintf("Failed to replicate: %v", err), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusOK)
	}
}

func deleteHandler(node *Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		key := vars["key"]

		if err := node.appendAndReplicate("DELETE", key, nil); err != nil {
			http.Error(w, fmt.Sprintf("Failed to replicate: %v", err), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusOK)
	}
}

type HeartbeatResponse struct {
	Term    int64 `json:"term"`
	Success bool  `json:"success"`
}

func (n *Node) heartbeatHandler(w http.ResponseWriter, r *http.Request) {
	var msg HeartbeatMessage
	if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	n.mu.Lock()

	if msg.Term > n.election.currentTerm {
		log.Printf("Node %s: Received heartbeat with higher term (%d > %d). Stepping down.", n.ID, msg.Term, n.election.currentTerm)
		n.stepDown(msg.Term)
	}

	// Prepare a response
	resp := HeartbeatResponse{
		Term:    n.election.currentTerm,
		Success: false, // Default to failure
	}

	// If a leader from an old term contacts us, we reject it.
	if msg.Term < n.election.currentTerm {
		// log.Printf("Node %s: Rejected heartbeat from old term %d (current is %d)", n.ID, msg.Term, n.election.currentTerm)
		// The response will contain our higher term, so the old leader learns it's outdated.
		n.mu.Unlock()
		writeJSON(w, http.StatusOK, resp)
		return
	} else {
		// If terms are equal, we accept the heartbeat from the current leader.
		// log.Printf("Node %s: Heartbeat received from leader %s for term %d.", n.ID, msg.LeaderID, msg.Term)
		n.election.leaderID = msg.LeaderID
		n.election.lastHeartbeat = time.Now() // Reset election timer
		n.election.state = Follower           // Ensure we are a follower
		resp.Success = true
		if msg.LeaderCommit > n.commitIndex {
			n.commitIndex = msg.LeaderCommit
			if int64(len(n.log)) < n.commitIndex {
				n.commitIndex = int64(len(n.log))
			}
			n.applyCommittedEntries()
		}
	}
	n.mu.Unlock()

	writeJSON(w, http.StatusOK, resp)
}
func (n *Node) voteHandler(w http.ResponseWriter, r *http.Request) {
	var request VoteRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "Invalid vote request format", http.StatusBadRequest)
		return
	}

	n.mu.Lock()

	response := VoteResponse{
		Term:        n.election.currentTerm,
		VoteGranted: false,
		VoterID:     n.ID,
	}

	// If request term is older, reject
	if request.Term < n.election.currentTerm {
		log.Printf("Node %s: Rejecting vote for %s - term too old (%d < %d)",
			n.ID, request.CandidateID, request.Term, n.election.currentTerm)
		n.mu.Unlock()
		n.sendVoteResponse(w, response)
		return
	}

	// If request term is newer, update our term and step down
	if request.Term > n.election.currentTerm {
		log.Printf("Node %s: Stepping down due to higher term vote request (%d > %d)",
			n.ID, request.Term, n.election.currentTerm)
		n.stepDown(request.Term)
		response.Term = request.Term
	}

	// Grant vote if:
	// 1. We haven't voted yet in this term, OR we already voted for this candidate
	// 2. Candidate's log is at least as up-to-date as ours (we'll implement this later)
	var lastLogIndex int64 = -1
	var lastLogTerm int64 = -1
	if len(n.log) > 0 {
		lastLogIndex = n.log[len(n.log)-1].Index
		lastLogTerm = n.log[len(n.log)-1].Term
	}

	// Candidate’s log must be at least as up-to-date as ours
	upToDate := (request.LastLogTerm > lastLogTerm) ||
		(request.LastLogTerm == lastLogTerm && request.LastLogIndex >= lastLogIndex)

	canVote := (n.election.votedFor == "" || n.election.votedFor == request.CandidateID) && upToDate

	if canVote {
		n.election.votedFor = request.CandidateID
		n.election.lastHeartbeat = time.Now() // Reset election timeout
		response.VoteGranted = true

		log.Printf("Node %s: Granted vote to %s for term %d",
			n.ID, request.CandidateID, request.Term)
	} else {
		log.Printf("Node %s: Rejected vote for %s (log not up-to-date or already voted)",
			n.ID, request.CandidateID)
	}
	n.mu.Unlock()

	n.sendVoteResponse(w, response)
}

func (n *Node) sendVoteResponse(w http.ResponseWriter, response VoteResponse) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (n *Node) statusHandler(w http.ResponseWriter, r *http.Request) {
	n.mu.RLock()
	election := n.election
	n.mu.RUnlock()

	status := NodeStatus{
		ID:            n.ID,
		State:         election.state.String(),
		Term:          election.currentTerm,
		LeaderID:      election.leaderID,
		VotedFor:      election.votedFor,
		LastHeartbeat: election.lastHeartbeat,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}

func (n *Node) sendAppendEntries(peerID string) bool {
	n.mu.RLock()

	peerAddr, ok := n.Peers[peerID]
	if !ok {
		n.mu.RUnlock()
		log.Printf("Error: could not find address for peer ID %s", peerID)
		return false
	}
	peerNextIndex := n.nextIndex[peerID]
	if peerNextIndex == 0 {
		peerNextIndex = 1
	}

	var entries []LogEntry
	prevLogIndex := peerNextIndex - 1
	var prevLogTerm int64 = 0

	if prevLogIndex > 0 && int(prevLogIndex) <= len(n.log) {
		prevLogTerm = n.log[prevLogIndex-1].Term
	}

	// Send entries from nextIndex onwards
	if int(peerNextIndex) <= len(n.log) {
		entries = n.log[peerNextIndex-1:]
	}

	request := AppendEntriesRequest{
		Term:         n.election.currentTerm,
		LeaderID:     n.ID,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.RUnlock()

	// Send request
	client := &http.Client{Timeout: 2 * time.Second}
	jsonData, err := json.Marshal(request)
	if err != nil {
		return false
	}

	url := fmt.Sprintf("http://%s/append-entries", peerAddr)
	resp, err := client.Post(url, "application/json", bytes.NewBuffer(jsonData))
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	var response AppendEntriesResponse
	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return false
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if response.Term > n.election.currentTerm {
		log.Printf("Node %s: Discovered higher term %d from peer. Stepping down.", n.ID, response.Term)
		n.stepDown(response.Term)
		return false
	}

	if response.Success {
		// Update nextIndex and matchIndex for this peer using its ID
		n.nextIndex[peerID] = request.PrevLogIndex + int64(len(request.Entries)) + 1
		n.matchIndex[peerID] = request.PrevLogIndex + int64(len(request.Entries))
		return true
	} else {
		// Log inconsistency - decrement nextIndex and retry, using the ID
		if n.nextIndex[peerID] > 1 {
			n.nextIndex[peerID]--
		}
		return false
	}
}

func (n *Node) appendEntriesHandler(w http.ResponseWriter, r *http.Request) {
	var request AppendEntriesRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "Invalid append entries format", http.StatusBadRequest)
		return
	}

	n.mu.Lock()

	response := AppendEntriesResponse{
		Term:    n.election.currentTerm,
		Success: false,
		NodeID:  n.ID,
	}

	// Reply false if term < currentTerm
	if request.Term < n.election.currentTerm {
		n.sendAppendEntriesResponse(w, response)
		return
	}

	// If RPC request or response contains term T > currentTerm: set currentTerm = T, convert to follower
	if request.Term > n.election.currentTerm {
		n.election.currentTerm = request.Term
		n.election.votedFor = ""
		n.election.state = Follower
	}

	// Reset election timeout
	n.election.lastHeartbeat = time.Now()
	n.election.leaderID = request.LeaderID

	// Reply false if log doesn't contain an entry at prevLogIndex whose term matches prevLogTerm
	if request.PrevLogIndex > 0 {
		if int(request.PrevLogIndex) > len(n.log) ||
			(request.PrevLogIndex <= int64(len(n.log)) && n.log[request.PrevLogIndex-1].Term != request.PrevLogTerm) {
			n.sendAppendEntriesResponse(w, response)
			return
		}
	}

	// If an existing entry conflicts with a new one (same index but different terms),
	// delete the existing entry and all that follow it
	for i, entry := range request.Entries {
		index := request.PrevLogIndex + int64(i) + 1
		if int(index) <= len(n.log) {
			if n.log[index-1].Term != entry.Term {
				// Conflict found - truncate log
				n.log = n.log[:index-1]
				break
			}
		}
	}

	// Append any new entries not already in the log
	for i, entry := range request.Entries {
		index := request.PrevLogIndex + int64(i) + 1
		if int(index) > len(n.log) {
			n.log = append(n.log, entry)
		}
	}

	// If leaderCommit > commitIndex, set commitIndex = min(leaderCommit ,index of last new entry)
	if request.LeaderCommit > n.commitIndex {
		n.commitIndex = request.LeaderCommit
		if int64(len(n.log)) < n.commitIndex {
			n.commitIndex = int64(len(n.log))
		}
		n.applyCommittedEntries()
	}

	response.Success = true
	n.mu.Unlock()
	n.sendAppendEntriesResponse(w, response)
}

func (n *Node) sendAppendEntriesResponse(w http.ResponseWriter, response AppendEntriesResponse) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func createRouter(node *Node) *mux.Router {
	router := mux.NewRouter()

	// Middleware to check for leadership
	leaderRequired := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if !node.isLeader() {
				node.forwardToCurrentLeader(w, r)
				return
			}
			next(w, r)
		}
	}

	router.HandleFunc("/put/{key}", leaderRequired(putHandler(node))).Methods("PUT")
	router.HandleFunc("/delete/{key}", leaderRequired(deleteHandler(node))).Methods("DELETE")

	router.HandleFunc("/get/{key}", getHandler(node)).Methods("GET")
	router.HandleFunc("/status", node.statusHandler).Methods("GET")
	router.HandleFunc("/heartbeat", node.heartbeatHandler).Methods("POST")
	router.HandleFunc("/vote", node.voteHandler).Methods("POST")
	router.HandleFunc("/append-entries", node.appendEntriesHandler).Methods("POST")
	router.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	}).Methods("GET")

	return router
}
