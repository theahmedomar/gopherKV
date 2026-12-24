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
	wal         *wal

	lastContact  map[string]time.Time
	heartbeating map[string]bool
	changed      chan struct{}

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
		Peers:         peers,
		election:      newElectionState(),
		store:         store,
		heartbeatChan: make(chan bool, 1),
		stopChan:      make(chan bool, 1),
		nextIndex:     make(map[string]int64),
		matchIndex:    make(map[string]int64),
		lastContact:   make(map[string]time.Time),
		heartbeating:  make(map[string]bool),
		changed:       make(chan struct{}),
	}
}

func (n *Node) quorum() int {
	return (len(n.Peers)+1)/2 + 1
}

func (n *Node) lastLog() (index, term int64) {
	if len(n.log) == 0 {
		return 0, 0
	}
	last := n.log[len(n.log)-1]
	return last.Index, last.Term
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

	client := &http.Client{Timeout: 5 * time.Second}

	targetURL := fmt.Sprintf("http://%s%s", leaderAddr, r.URL.Path)
	if r.URL.RawQuery != "" {
		targetURL += "?" + r.URL.RawQuery
	}

	proxyReq, err := http.NewRequest(r.Method, targetURL, r.Body)
	if err != nil {
		http.Error(w, "Failed to create proxy request", http.StatusInternalServerError)
		return
	}

	for key, values := range r.Header {
		for _, value := range values {
			proxyReq.Header.Add(key, value)
		}
	}

	resp, err := client.Do(proxyReq)
	if err != nil {
		http.Error(w, "Failed to contact leader", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for key, values := range resp.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(resp.StatusCode)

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

	log.Printf("Node %s recovered: term=%d, state=%s", n.ID, n.election.currentTerm, n.election.state)
}

// stepDown requires n.mu.
func (n *Node) stepDown(newTerm int64) {
	log.Printf("Node %s: Stepping down for term %d", n.ID, newTerm)
	if newTerm > n.election.currentTerm {
		n.election.currentTerm = newTerm
		n.election.votedFor = ""
		n.persist(n.voteRecord())
	}
	n.election.state = Follower
	n.election.leaderID = ""
	n.election.votes = make(map[string]bool)
	n.election.lastHeartbeat = time.Now()
	n.notify()
}

func (n *Node) becomeLeader() {
	log.Printf("Node %s: Becoming leader for term %d", n.ID, n.election.currentTerm)
	n.election.state = Leader
	n.election.leaderID = n.ID
	n.election.votes = make(map[string]bool)

	n.nextIndex = make(map[string]int64)
	n.matchIndex = make(map[string]int64)
	lastLogIndex, _ := n.lastLog()

	for peerID := range n.Peers {
		n.nextIndex[peerID] = lastLogIndex + 1
		n.matchIndex[peerID] = 0
		n.lastContact[peerID] = time.Now()
	}

	// Committing an entry from this term also commits everything before it.
	n.appendLocal(opNoop, "", nil)
}
