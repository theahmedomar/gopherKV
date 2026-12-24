package main

import (
	"encoding/json"
	"fmt"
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

func (n *Node) statusHandler(w http.ResponseWriter, r *http.Request) {
	status := n.status()
	writeJSON(w, http.StatusOK, NodeStatus{
		ID:            n.ID,
		State:         status.Role.String(),
		Term:          status.Term,
		LeaderID:      status.LeaderID,
		VotedFor:      status.VotedFor,
		LastHeartbeat: status.LastHeartbeat,
	})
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
	router.HandleFunc(votePath, node.voteHandler).Methods("POST")
	router.HandleFunc(appendPath, node.appendEntriesHandler).Methods("POST")
	router.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	}).Methods("GET")

	return router
}
