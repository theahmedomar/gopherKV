package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gorilla/mux"
)

func main() {

	hostname := getEnv("HOSTNAME", "")
	if hostname == "" {
		var err error
		hostname, err = os.Hostname()
		if err != nil {
			log.Fatalf("Could not get hostname: %v", err)
		}
	}

	snapshotPath := flag.String("path", getEnv("SNAPSHOT_PATH", "./"), "path to the directory containing the periodic snapshot")
	advertiseAddr := getEnv("ADVERTISE_ADDR", hostname+":8080")

	flag.Parse()

	serviceName := os.Getenv("SERVICE_NAME")
	if serviceName == "" {
		log.Fatal("SERVICE_NAME environment variable not set")
	}

	if err := os.MkdirAll(*snapshotPath, 0755); err != nil {
		log.Fatalf("Failed to create snapshot directory %s: %v", *snapshotPath, err)
	}

	savePath := fmt.Sprintf("%s/snapshot-%s.gob", *snapshotPath, hostname)

	store := &kvStore{
		data: make(map[string]interface{}),
	}

	localIPs, err := getLocalIPs()
	if err != nil {
		log.Fatalf("Could not get local IP addresses: %v", err)
	}

	var allNodes map[string]string
	for {
		allNodes, err = discoverNodes(serviceName)
		if err == nil && len(allNodes) == 5 {
			log.Printf("Successfully discovered all 5 nodes: %v", allNodes)
			break
		}
		log.Printf("Failed to discover all nodes (found %d, need 5). Retrying... Error: %v", len(allNodes), err)
		time.Sleep(5 * time.Second)
	}

	localIPSet := make(map[string]struct{})
	for _, ip := range localIPs {
		localIPSet[ip] = struct{}{}
	}

	var nodeID string
	peers := make(map[string]string)
	for _, localIP := range localIPs {
		if _, exists := allNodes[localIP]; exists {
			nodeID = localIP
			for id, peerAddr := range allNodes {
				if id != nodeID {
					peers[id] = peerAddr
				}
			}
			break
		}
	}

	if nodeID == "" {
		log.Fatalf("Fatal: Could not find self in discovered nodes. Local IPs: %v", localIPs)
	}

	node := newNode(nodeID, advertiseAddr, peers, store)
	log.Printf("Discovered peers: %v", peers)

	log.Printf("Identified self as: %s", nodeID)
	loadSnapshot(store, node, savePath)

	node.handleRecovery()
	if len(peers) > 0 {
		log.Println("Waiting for cluster synchronization...")
		node.waitForClusterSync()
	}
	go node.runHeartbeatSender()
	go node.runElectionLoop()

	router := mux.NewRouter()
	router.HandleFunc("/put/{key}", func(w http.ResponseWriter, r *http.Request) {
		if !node.isLeader() {
			node.forwardToCurrentLeader(w, r)
			return
		}
		putHandler(node)(w, r)
	}).Methods("PUT")
	router.HandleFunc("/get/{key}", getHandler(node)).Methods("GET")
	router.HandleFunc("/delete/{key}", func(w http.ResponseWriter, r *http.Request) {
		if !node.isLeader() {
			node.forwardToCurrentLeader(w, r)
			return
		}
		deleteHandler(node)(w, r)
	}).Methods("DELETE")
	router.HandleFunc("/heartbeat", node.heartbeatHandler).Methods("POST")
	router.HandleFunc("/status", node.statusHandler).Methods("GET")
	router.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}).Methods("GET")
	router.HandleFunc("/vote", node.voteHandler).Methods("POST")
	router.HandleFunc("/append-entries", node.appendEntriesHandler).Methods("POST")

	ticker := time.NewTicker(1 * time.Minute)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	srv := &http.Server{
		Addr:         node.SelfAddr,
		Handler:      router,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		for range ticker.C {
			snapshot(store, node, savePath)
		}
	}()

	go func() {
		<-quit
		log.Println("Shutting down... saving final snapshot")
		snapshot(store, node, savePath)
		ticker.Stop()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := srv.Shutdown(ctx); err != nil {
			log.Fatalf("Server forced to shutdown: %v", err)
		}
	}()

	log.Println("Server started on port", node.SelfAddr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("Server error: %v", err)
	}

	log.Println("Server exited")
}
