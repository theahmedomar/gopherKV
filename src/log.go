package main

import (
	"fmt"
	"log"
	"slices"
	"time"
)

const commitTimeout = 2 * time.Second

const (
	opPut    = "PUT"
	opDelete = "DELETE"
	opNoop   = "NOOP"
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
	Term         int64  `json:"term"`
	Success      bool   `json:"success"`
	NodeID       string `json:"node_id"`
	LastLogIndex int64  `json:"last_log_index"`
}

// appendLocal requires n.mu.
func (n *Node) appendLocal(operation, key string, value interface{}) LogEntry {
	entry := LogEntry{
		Index:     int64(len(n.log)) + 1,
		Term:      n.election.currentTerm,
		Operation: operation,
		Key:       key,
		Value:     value,
		Timestamp: time.Now(),
	}
	n.persist(walRecord{Type: recordEntry, Entry: &entry})
	n.log = append(n.log, entry)
	log.Printf("Node %s: Appended log entry %d: %s %s", n.ID, entry.Index, operation, key)
	return entry
}

func (n *Node) appendAndReplicate(operation, key string, value interface{}) error {
	n.mu.Lock()
	if n.election.state != Leader {
		n.mu.Unlock()
		return fmt.Errorf("not leader")
	}
	entry := n.appendLocal(operation, key, value)
	n.mu.Unlock()

	for peerID := range n.Peers {
		go n.sendAppendEntries(peerID)
	}
	return n.waitForCommit(entry)
}

func (n *Node) waitForCommit(entry LogEntry) error {
	timeout := time.NewTimer(commitTimeout)
	defer timeout.Stop()

	for {
		n.mu.RLock()
		committed := n.commitIndex >= entry.Index && n.log[entry.Index-1].Term == entry.Term
		leading := n.election.state == Leader && n.election.currentTerm == entry.Term
		changed := n.changed
		n.mu.RUnlock()

		if committed {
			return nil
		}
		if !leading {
			return fmt.Errorf("lost leadership before entry %d committed", entry.Index)
		}

		select {
		case <-changed:
		case <-timeout.C:
			return fmt.Errorf("entry %d not committed within %v", entry.Index, commitTimeout)
		}
	}
}

// notify wakes waitForCommit callers. Requires n.mu.
func (n *Node) notify() {
	close(n.changed)
	n.changed = make(chan struct{})
}

// advanceCommit requires n.mu.
func (n *Node) advanceCommit() {
	matched := []int64{int64(len(n.log))}
	for peerID := range n.Peers {
		matched = append(matched, n.matchIndex[peerID])
	}
	slices.Sort(matched)
	index := matched[len(matched)-n.quorum()]

	// Entries from earlier terms only commit through one from the current term.
	if index > n.commitIndex && n.log[index-1].Term == n.election.currentTerm {
		n.commitIndex = index
		n.applyCommittedEntries()
		n.notify()
	}
}

func (n *Node) applyCommittedEntries() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		entry := n.log[n.lastApplied-1]

		n.store.mu.Lock()
		switch entry.Operation {
		case opPut:
			n.store.data[entry.Key] = entry.Value
			log.Printf("Node %s: Applied PUT %s=%v (index %d)", n.ID, entry.Key, entry.Value, entry.Index)
		case opDelete:
			delete(n.store.data, entry.Key)
			log.Printf("Node %s: Applied DELETE %s (index %d)", n.ID, entry.Key, entry.Index)
		}
		n.store.mu.Unlock()
	}
}
