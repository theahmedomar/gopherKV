package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"slices"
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

// encoding/json stops decoding at 10,000 levels, and the log wraps values in a
// few more, so a value near that limit could be stored but never read back.
const maxValueDepth = 100

func nestedDeeperThan(value interface{}, limit int) bool {
	if limit < 0 {
		return true
	}
	switch v := value.(type) {
	case []interface{}:
		for _, child := range v {
			if nestedDeeperThan(child, limit-1) {
				return true
			}
		}
	case map[string]interface{}:
		for _, child := range v {
			if nestedDeeperThan(child, limit-1) {
				return true
			}
		}
	}
	return false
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
		if nestedDeeperThan(value, maxValueDepth) {
			http.Error(w, "Value is nested too deeply", http.StatusBadRequest)
			return
		}

		if err := node.appendAndReplicate(opPut, key, value); err != nil {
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

		if err := node.appendAndReplicate(opDelete, key, nil); err != nil {
			http.Error(w, fmt.Sprintf("Failed to replicate: %v", err), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusOK)
	}
}

func (n *Node) voteHandler(w http.ResponseWriter, r *http.Request) {
	var request VoteRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "Invalid vote request format", http.StatusBadRequest)
		return
	}
	if _, ok := n.Peers[request.CandidateID]; !ok {
		http.Error(w, "Unknown candidate", http.StatusBadRequest)
		return
	}

	n.mu.Lock()

	response := VoteResponse{
		Term:        n.election.currentTerm,
		VoteGranted: false,
		VoterID:     n.ID,
	}

	if request.Term < n.election.currentTerm {
		log.Printf("Node %s: Rejecting vote for %s - term too old (%d < %d)",
			n.ID, request.CandidateID, request.Term, n.election.currentTerm)
		n.mu.Unlock()
		n.sendVoteResponse(w, response)
		return
	}

	if request.Term > n.election.currentTerm {
		log.Printf("Node %s: Stepping down due to higher term vote request (%d > %d)",
			n.ID, request.Term, n.election.currentTerm)
		n.stepDown(request.Term)
		response.Term = request.Term
	}

	lastLogIndex, lastLogTerm := n.lastLog()

	upToDate := (request.LastLogTerm > lastLogTerm) ||
		(request.LastLogTerm == lastLogTerm && request.LastLogIndex >= lastLogIndex)

	canVote := (n.election.votedFor == "" || n.election.votedFor == request.CandidateID) && upToDate

	if canVote {
		if n.election.votedFor == "" {
			n.election.votedFor = request.CandidateID
			n.persist(n.voteRecord())
		}
		n.election.lastHeartbeat = time.Now()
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
	election := *n.election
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

func (n *Node) sendAppendEntries(peerID string) {
	n.mu.RLock()
	if n.election.state != Leader {
		n.mu.RUnlock()
		return
	}
	next := n.nextIndex[peerID]
	request := AppendEntriesRequest{
		Term:         n.election.currentTerm,
		LeaderID:     n.ID,
		PrevLogIndex: next - 1,
		Entries:      slices.Clone(n.log[next-1:]),
		LeaderCommit: n.commitIndex,
	}
	if request.PrevLogIndex > 0 {
		request.PrevLogTerm = n.log[request.PrevLogIndex-1].Term
	}
	n.mu.RUnlock()

	response, err := postAppendEntries(n.Peers[peerID], request)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if response.Term > n.election.currentTerm {
		log.Printf("Node %s: Discovered higher term %d from peer. Stepping down.", n.ID, response.Term)
		n.stepDown(response.Term)
		return
	}
	if n.election.state != Leader || n.election.currentTerm != request.Term {
		return
	}
	n.lastContact[peerID] = time.Now()

	if response.Success {
		match := request.PrevLogIndex + int64(len(request.Entries))
		if match > n.matchIndex[peerID] {
			n.matchIndex[peerID] = match
			n.advanceCommit()
		}
		n.nextIndex[peerID] = max(n.nextIndex[peerID], n.matchIndex[peerID]+1)
	} else if n.nextIndex[peerID] == next {
		n.nextIndex[peerID] = max(n.matchIndex[peerID]+1, min(next-1, response.LastLogIndex+1))
	}
}

func postAppendEntries(addr string, request AppendEntriesRequest) (*AppendEntriesResponse, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Post(fmt.Sprintf("http://%s/append-entries", addr), "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("append entries: %s", resp.Status)
	}
	var response AppendEntriesResponse
	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (n *Node) appendEntriesHandler(w http.ResponseWriter, r *http.Request) {
	var request AppendEntriesRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "Invalid append entries format", http.StatusBadRequest)
		return
	}
	if err := n.validate(request); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	n.sendAppendEntriesResponse(w, n.handleAppendEntries(request))
}

func (n *Node) validate(request AppendEntriesRequest) error {
	if _, ok := n.Peers[request.LeaderID]; !ok {
		return fmt.Errorf("unknown leader %q", request.LeaderID)
	}
	if request.PrevLogIndex < 0 {
		return fmt.Errorf("negative prev_log_index")
	}
	for i, entry := range request.Entries {
		if entry.Index != request.PrevLogIndex+int64(i)+1 {
			return fmt.Errorf("entry %d out of sequence", entry.Index)
		}
	}
	return nil
}

func (n *Node) handleAppendEntries(request AppendEntriesRequest) (response AppendEntriesResponse) {
	n.mu.Lock()
	defer n.mu.Unlock()

	defer func() {
		response.NodeID = n.ID
		response.Term = n.election.currentTerm
		response.LastLogIndex = int64(len(n.log))
	}()

	if request.Term < n.election.currentTerm {
		return response
	}
	if request.Term > n.election.currentTerm {
		n.stepDown(request.Term)
	}
	n.election.state = Follower
	n.election.leaderID = request.LeaderID
	n.election.lastHeartbeat = time.Now()

	prev := request.PrevLogIndex
	if prev > int64(len(n.log)) || (prev > 0 && n.log[prev-1].Term != request.PrevLogTerm) {
		return response
	}

	for _, entry := range request.Entries {
		if entry.Index <= n.commitIndex && n.log[entry.Index-1].Term != entry.Term {
			log.Printf("Node %s: Refusing to overwrite committed entry %d", n.ID, entry.Index)
			return response
		}
	}
	n.mergeEntries(request.Entries)

	// Only entries this request vouches for may commit.
	verified := prev + int64(len(request.Entries))
	if commit := min(request.LeaderCommit, verified); commit > n.commitIndex {
		n.commitIndex = commit
		n.applyCommittedEntries()
	}

	response.Success = true
	return response
}

// mergeEntries requires n.mu.
func (n *Node) mergeEntries(entries []LogEntry) {
	var records []walRecord
	for i, entry := range entries {
		if entry.Index <= int64(len(n.log)) {
			if n.log[entry.Index-1].Term == entry.Term {
				continue
			}
			records = append(records, walRecord{Type: recordTruncate, Index: entry.Index})
			n.log = n.log[:entry.Index-1]
		}
		records = append(records, walRecord{Type: recordEntry, Entry: &entries[i]})
		n.log = append(n.log, entry)
	}
	n.persist(records...)
}

func (n *Node) sendAppendEntriesResponse(w http.ResponseWriter, response AppendEntriesResponse) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func createRouter(node *Node) *mux.Router {
	router := mux.NewRouter()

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
	router.HandleFunc("/vote", node.voteHandler).Methods("POST")
	router.HandleFunc("/append-entries", node.appendEntriesHandler).Methods("POST")
	router.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	}).Methods("GET")

	return router
}
