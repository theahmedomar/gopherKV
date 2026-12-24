package main

import (
	"fmt"
	"log"
	"time"

	"gopherKV/raft"
)

const commitTimeout = 2 * time.Second

const (
	opPut    = "PUT"
	opDelete = "DELETE"
)

func (n *Node) appendAndReplicate(operation, key string, value interface{}) error {
	n.mu.Lock()
	entry, out, err := n.raft.Propose(time.Now(), operation, key, value)
	if err == raft.ErrNotLeader {
		n.mu.Unlock()
		return err
	}
	n.handle(out, err)
	n.mu.Unlock()
	return n.waitForCommit(entry)
}

func (n *Node) waitForCommit(entry raft.Entry) error {
	timeout := time.NewTimer(commitTimeout)
	defer timeout.Stop()

	for {
		n.mu.RLock()
		committed := n.raft.Committed(entry)
		status := n.raft.Status()
		changed := n.changed
		n.mu.RUnlock()

		if committed {
			return nil
		}
		if status.Role != raft.Leader || status.Term != entry.Term {
			return fmt.Errorf("lost leadership before entry %d committed", entry.Index)
		}

		select {
		case <-changed:
		case <-timeout.C:
			return fmt.Errorf("entry %d not committed within %v", entry.Index, commitTimeout)
		}
	}
}

// apply requires n.mu.
func (n *Node) apply(entries []raft.Entry) {
	n.store.mu.Lock()
	defer n.store.mu.Unlock()
	for _, entry := range entries {
		switch entry.Operation {
		case opPut:
			n.store.data[entry.Key] = entry.Value
			log.Printf("Node %s: Applied PUT %s=%v (index %d)", n.ID, entry.Key, entry.Value, entry.Index)
		case opDelete:
			delete(n.store.data, entry.Key)
			log.Printf("Node %s: Applied DELETE %s (index %d)", n.ID, entry.Key, entry.Index)
		}
	}
}
