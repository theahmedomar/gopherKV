package main

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"gopherKV/raft"
)

const tickInterval = 10 * time.Millisecond

type Node struct {
	ID       string
	SelfAddr string
	Peers    map[string]string
	store    *kvStore

	mu           sync.RWMutex
	raft         *raft.Raft
	wal          *wal
	heartbeating map[string]bool
	changed      chan struct{}

	stopChan chan struct{}
}

func newNode(id, addr string, peers map[string]string, store *kvStore) *Node {
	return &Node{
		ID:           id,
		SelfAddr:     addr,
		Peers:        peers,
		store:        store,
		heartbeating: make(map[string]bool),
		changed:      make(chan struct{}),
		stopChan:     make(chan struct{}),
	}
}

func (n *Node) status() raft.Status {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.raft.Status()
}

func (n *Node) isLeader() bool {
	return n.status().Role == raft.Leader
}

func (n *Node) runTicker() {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopChan:
			return
		case <-ticker.C:
			n.mu.Lock()
			n.handle(n.raft.Tick(time.Now()))
			n.mu.Unlock()
		}
	}
}

// step returns the reply to m, if it was a request.
func (n *Node) step(m raft.Message) (raft.Message, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	out, err := n.raft.Step(time.Now(), m)
	if errors.Is(err, raft.ErrInvalid) {
		return raft.Message{}, err
	}
	return n.handle(out, err), nil
}

// handle carries out what Raft decided. Requires n.mu, so that entries are
// applied in order.
func (n *Node) handle(out raft.Output, err error) (reply raft.Message) {
	if err != nil {
		log.Fatalf("Node %s: cannot persist Raft state: %v", n.ID, err)
	}

	wake := len(out.Committed) > 0
	for _, e := range out.Events {
		log.Printf("Node %s: %s term=%d index=%d peer=%s %s", e.Node, e.Kind, e.Term, e.Index, e.Peer, e.Reason)
		wake = wake || e.Kind == raft.SteppedDown
	}
	n.apply(out.Committed)
	if wake {
		close(n.changed)
		n.changed = make(chan struct{})
	}

	for _, m := range out.Messages {
		switch {
		case m.VoteResponse != nil || m.AppendResponse != nil:
			reply = m
		case !m.Heartbeat:
			go n.send(m)
		case !n.heartbeating[m.To]:
			n.heartbeating[m.To] = true
			go func() {
				n.send(m)
				n.mu.Lock()
				n.heartbeating[m.To] = false
				n.mu.Unlock()
			}()
		}
	}
	return reply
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
	leaderID := n.status().LeaderID
	if leaderID == n.ID {
		return n.SelfAddr
	}
	return n.Peers[leaderID]
}
