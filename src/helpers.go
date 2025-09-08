package main

import (
	"encoding/gob"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
)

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

func discoverPeers(serviceName string, localIPs []string) (map[string]string, string, error) {
	peers := make(map[string]string)
	var selfID string

	ips, err := net.LookupHost(serviceName)
	if err != nil {
		return nil, "", err
	}

	port := getEnv("PEER_PORT", "8080")

	localIPSet := make(map[string]struct{})
	for _, ip := range localIPs {
		localIPSet[ip] = struct{}{}
	}

	for _, ip := range ips {
		names, err := net.LookupAddr(ip)
		if err != nil {
			log.Printf("Warning: could not perform reverse lookup for IP %s: %v", ip, err)
			continue
		}

		var nodeID string
		if len(names) > 0 {
			fqdn := strings.TrimSuffix(names[0], ".")
			nodeID = strings.Split(fqdn, ".")[0]
		} else {
			log.Printf("Warning: reverse lookup for IP %s returned no names", ip)
			continue
		}

		// Check if the discovered IP belongs to this node.
		if _, isLocal := localIPSet[ip]; isLocal {
			selfID = nodeID
			continue // Don't add self to the peers map.
		}

		addr := fmt.Sprintf("%s:%s", ip, port)
		peers[nodeID] = addr
	}

	if selfID == "" {
		return nil, "", fmt.Errorf("could not determine self ID from discovered peers")
	}

	return peers, selfID, nil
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

func snapshot(store *kvStore, snapshotPath string) {
	store.mu.RLock()
	dataCopy := make(map[string]interface{}, len(store.data))
	for k, v := range store.data {
		dataCopy[k] = v
	}
	store.mu.RUnlock() //

	file, err := os.Create(snapshotPath)
	if err != nil {
		log.Printf("Failed to create snapshot file: %v", err)
		return
	}
	defer file.Close()

	encoder := gob.NewEncoder(file)
	if err := encoder.Encode(dataCopy); err != nil {
		log.Printf("Failed to encode snapshot: %v", err)
		return
	}
	log.Println("Snapshot saved successfully")
}

func loadSnapshot(store *kvStore, snapshotPath string) {
	store.mu.Lock()
	defer store.mu.Unlock()
	file, err := os.Open(snapshotPath)
	if os.IsNotExist(err) {
		log.Println("No snapshot found, starting fresh")
		return
	}

	decoder := gob.NewDecoder(file)
	defer file.Close()

	if err := decoder.Decode(&store.data); err != nil {
		log.Println(err)
	}
}
