package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"
)

type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

type Node struct {
	ID       string
	SelfAddr string
	Peers    map[string]string
	election *ElectionState
	store    *kvStore

	log         []LogEntry
	commitIndex int64
	lastApplied int64
	nextIndex   map[string]int64
	matchIndex  map[string]int64

	mu sync.RWMutex

	heartbeatChan chan bool
	stopChan      chan bool
}

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	}
	return "Unknown"
}

func newNode(id, addr string, peers map[string]string, store *kvStore) *Node {

	return &Node{
		ID:            id,
		SelfAddr:      addr,
		Peers:         peers, // Use addresses as keys
		election:      newElectionState(),
		store:         store,
		heartbeatChan: make(chan bool, 1),
		stopChan:      make(chan bool, 1),
		nextIndex:     make(map[string]int64),
		matchIndex:    make(map[string]int64),
	}
}

func (n *Node) isLeader() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.election.state == Leader
}

func (n *Node) forwardToCurrentLeader(w http.ResponseWriter, r *http.Request) {
	leaderAddr := n.getCurrentLeaderAddr()

	if leaderAddr == "" {
		http.Error(w, "No leader available", http.StatusServiceUnavailable)
		return
	}

	// Forward the request to the leader
	client := &http.Client{Timeout: 5 * time.Second}

	targetURL := fmt.Sprintf("http://%s%s", leaderAddr, r.URL.Path)
	if r.URL.RawQuery != "" {
		targetURL += "?" + r.URL.RawQuery
	}

	// Create new request
	proxyReq, err := http.NewRequest(r.Method, targetURL, r.Body)
	if err != nil {
		http.Error(w, "Failed to create proxy request", http.StatusInternalServerError)
		return
	}

	// Copy headers
	for key, values := range r.Header {
		for _, value := range values {
			proxyReq.Header.Add(key, value)
		}
	}

	// Send request to leader
	resp, err := client.Do(proxyReq)
	if err != nil {
		http.Error(w, "Failed to contact leader", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	// Copy response back
	for key, values := range resp.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(resp.StatusCode)

	// Copy response body
	if _, err := io.Copy(w, resp.Body); err != nil {
		log.Printf("Error copying response body: %v", err)
	}
}

func (n *Node) getCurrentLeaderAddr() string {
	n.mu.RLock()
	leaderID := n.election.leaderID
	selfID := n.ID
	selfAddr := n.SelfAddr
	n.mu.RUnlock()

	if leaderID == "" {
		return ""
	}
	if leaderID == selfID {
		return selfAddr
	}

	return n.findPeerAddr(leaderID)
}

func (n *Node) findPeerAddr(nodeID string) string {

	if addr, ok := n.Peers[nodeID]; ok {
		log.Print(nodeID, addr)
		return addr
	}
	return ""
}

func (n *Node) handleRecovery() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.election.state = Follower
	n.election.leaderID = ""
	n.election.lastHeartbeat = time.Now()

	//n.election.resetElectionTimeout()

	log.Printf("Node %s recovered: term=%d, state=%s", n.ID, n.election.currentTerm, n.election.state)
}

func (n *Node) stepDown(newTerm int64) {
	log.Printf("Node %s: Stepping down for term %d", n.ID, newTerm)
	n.election.currentTerm = newTerm
	n.election.state = Follower
	n.election.votedFor = ""
	n.election.leaderID = ""
	n.election.votes = make(map[string]bool)
	n.election.lastHeartbeat = time.Now()
}

func (n *Node) becomeLeader() {
	log.Printf("Node %s: Becoming leader for term %d", n.ID, n.election.currentTerm)
	n.election.state = Leader
	n.election.leaderID = n.ID
	n.election.votes = make(map[string]bool)

	n.nextIndex = make(map[string]int64)
	n.matchIndex = make(map[string]int64)
	lastLogIndex := int64(0)
	if len(n.log) > 0 {
		lastLogIndex = n.log[len(n.log)-1].Index
	}

	for peerID := range n.Peers {
		n.nextIndex[peerID] = lastLogIndex + 1
		n.matchIndex[peerID] = 0
	}
}

func (n *Node) waitForClusterSync() bool {
	timeout := time.NewTimer(30 * time.Second)
	defer timeout.Stop()

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-timeout.C:
			log.Printf("Cluster sync timeout - proceeding anyway")
			return false
		case <-ticker.C:
			heartbeat := HeartbeatMessage{
				Term:         n.election.currentTerm,
				LeaderID:     n.election.leaderID,
				LeaderCommit: n.commitIndex,
			}
			for peerID, peerAddr := range n.Peers {
				err := n.sendHeartbeatToPeer(peerAddr, heartbeat)
				if err == nil {
					log.Printf("Successfully contacted peer %s, cluster seems healthy", peerID)
					return true
				}
			}
			log.Printf("No peers responding, retrying...")
		}
	}
}
