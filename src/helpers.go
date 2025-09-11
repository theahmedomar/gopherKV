package main

import (
	"encoding/gob"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
)

type persistentState struct {
	CurrentTerm int64                  `json:"current_term"`
	VotedFor    string                 `json:"voted_for"`
	Data        map[string]interface{} `json:"data"`
}

func getLocalIPs() ([]string, error) {
	var ips []string
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				ips = append(ips, ipnet.IP.String())
			}
		}
	}
	return ips, nil
}

func discoverNodes(serviceName string) (map[string]string, error) {
	nodes := make(map[string]string)
	ips, err := net.LookupHost(serviceName)
	if err != nil {
		return nil, fmt.Errorf("could not lookup host %s: %w", serviceName, err)
	}

	port := getEnv("PEER_PORT", "8080")

	for _, ip := range ips {
		nodeID := ip
		addr := fmt.Sprintf("%s:%s", ip, port)
		nodes[nodeID] = addr
	}

	return nodes, nil
}
func writeJSON(w http.ResponseWriter, status int, payload interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(payload)
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func snapshot(store *kvStore, node *Node, snapshotPath string) {
	store.mu.RLock()
	node.mu.RLock()

	state := persistentState{
		CurrentTerm: node.election.currentTerm,
		VotedFor:    node.election.votedFor,
		Data:        make(map[string]interface{}, len(store.data)),
	}

	for k, v := range store.data {
		state.Data[k] = v
	}

	store.mu.RUnlock()
	node.mu.RUnlock()

	file, err := os.Create(snapshotPath)
	if err != nil {
		log.Printf("Failed to create snapshot file: %v", err)
		return
	}
	defer file.Close()

	encoder := gob.NewEncoder(file)
	if err := encoder.Encode(state); err != nil {
		log.Printf("Failed to encode snapshot: %v", err)
		return
	}
}

func loadSnapshot(store *kvStore, node *Node, snapshotPath string) {
	store.mu.Lock()
	node.mu.Lock()
	defer store.mu.Unlock()
	defer node.mu.Unlock()

	file, err := os.Open(snapshotPath)
	if os.IsNotExist(err) {
		log.Println("No snapshot found, starting fresh")
		return
	}
	defer file.Close()

	var state persistentState
	decoder := gob.NewDecoder(file)
	if err := decoder.Decode(&state); err != nil {
		log.Printf("Failed to decode snapshot: %v", err)
		return
	}

	store.data = state.Data
	node.election.currentTerm = state.CurrentTerm
	node.election.votedFor = state.VotedFor

	log.Printf("Restored state: term=%d, votedFor=%s", node.election.currentTerm, node.election.votedFor)
}
