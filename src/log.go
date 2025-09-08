package main

import (
	"fmt"
	"log"
	"time"
)

type LogEntry struct {
	Index     int64       `json:"index"`
	Term      int64       `json:"term"`
	Operation string      `json:"operation"`
	Key       string      `json:"key"`
	Value     interface{} `json:"value"`
	Timestamp time.Time   `json:"timestamp"`
}

type AppendEntriesRequest struct {
	Term         int64      `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex int64      `json:"prev_log_index"`
	PrevLogTerm  int64      `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int64      `json:"leader_commit"`
}

type AppendEntriesResponse struct {
	Term    int64  `json:"term"`
	Success bool   `json:"success"`
	NodeID  string `json:"node_id"`
}

func (n *Node) appendAndReplicate(operation, key string, value interface{}) error {
	n.mu.Lock()
	if n.election.state != Leader {
		n.mu.Unlock()
		return fmt.Errorf("not leader")
	}

	entry := LogEntry{
		Index:     int64(len(n.log)) + 1,
		Term:      n.election.currentTerm,
		Operation: operation,
		Key:       key,
		Value:     value,
		Timestamp: time.Now(),
	}
	n.log = append(n.log, entry)
	log.Printf("Node %s: Appended log entry %d: %s %s", n.ID, entry.Index, operation, key)
	n.mu.Unlock()

	resultChan := make(chan error, 1)
	go n.replicateToFollowers(entry.Index, resultChan)

	return <-resultChan
}

// It now takes a channel to report the result.
func (n *Node) replicateToFollowers(entryIndex int64, resultChan chan error) {
	totalNodes := len(n.Peers) + 1
	majority := totalNodes/2 + 1

	var successCount int32 = 1 // Start with 1 for the leader itself

	// Use a channel to gather results from goroutines
	replicationResults := make(chan bool, len(n.Peers))

	for peerID := range n.Peers {
		go func(id string) {
			replicationResults <- n.sendAppendEntries(id)
		}(peerID)
	}

	// Wait for all responses or until a majority is reached
	for i := 0; i < len(n.Peers); i++ {
		if <-replicationResults {
			successCount++
		}
		// Check for majority after each result
		if int(successCount) >= majority {
			break
		}
		// Check if it's impossible to reach majority
		if len(n.Peers)-i-1+int(successCount) < majority {
			break
		}
	}

	if int(successCount) >= majority {
		n.mu.Lock()
		// Only commit if the entryIndex is from the current leader's term.
		// This is a crucial safety check in Raft.
		if len(n.log) > 0 && n.log[entryIndex-1].Term == n.election.currentTerm {
			if entryIndex > n.commitIndex {
				n.commitIndex = entryIndex
				n.applyCommittedEntries()
			}
			resultChan <- nil // Success
		} else {
			// This can happen if the leader has changed since the operation started.
			resultChan <- fmt.Errorf("leader changed or log is outdated, could not commit index %d", entryIndex)
		}
		n.mu.Unlock()
	} else {
		resultChan <- fmt.Errorf("failed to replicate to majority: %d/%d", successCount, totalNodes)
	}
}

func (n *Node) applyCommittedEntries() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		entry := n.log[n.lastApplied-1]

		n.store.mu.Lock()
		switch entry.Operation {
		case "PUT":
			n.store.data[entry.Key] = entry.Value
			log.Printf("Node %s: Applied PUT %s=%v (index %d)", n.ID, entry.Key, entry.Value, entry.Index)
		case "DELETE":
			delete(n.store.data, entry.Key)
			log.Printf("Node %s: Applied DELETE %s (index %d)", n.ID, entry.Key, entry.Index)
		}
		n.store.mu.Unlock()
	}
}
