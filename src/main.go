package main

import (
	"context"
	"errors"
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

type Config struct {
	SnapshotPath  string
	AdvertiseAddr string
	ServiceName   string
	Hostname      string
}

// Main orchestrates the application startup and shutdown.
func main() {
	// 1. Initialize configuration
	cfg, err := initConfig()
	if err != nil {
		log.Fatalf("Configuration error: %v", err)
	}

	// 2. Set up the distributed node
	store := &kvStore{data: make(map[string]interface{})}
	node, err := setupNode(cfg, store)
	if err != nil {
		log.Fatalf("Failed to set up node: %v", err)
	}

	// 3. Create the HTTP router
	router := createRouter(node)

	// 4. Run the server and handle graceful shutdown
	if err := run(node, store, router, cfg); err != nil {
		log.Fatalf("Server error: %v", err)
	}

	log.Println("Server exited gracefully")
}

func initConfig() (*Config, error) {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = getEnv("HOSTNAME", "")
		if hostname == "" {
			return nil, fmt.Errorf("could not get hostname: %v", err)
		}
	}

	cfg := &Config{
		Hostname: hostname,
	}

	flag.StringVar(&cfg.SnapshotPath, "path", getEnv("SNAPSHOT_PATH", "./"), "path to the directory containing the periodic snapshot")
	flag.Parse()

	cfg.AdvertiseAddr = getEnv("ADVERTISE_ADDR", fmt.Sprintf("%s:8080", hostname))
	cfg.ServiceName = os.Getenv("SERVICE_NAME")
	if cfg.ServiceName == "" {
		return nil, errors.New("SERVICE_NAME environment variable not set")
	}

	return cfg, nil
}

// setupNode handles the discovery and initialization of the Raft node.
func setupNode(cfg *Config, store *kvStore) (*Node, error) {
	if err := os.MkdirAll(cfg.SnapshotPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create snapshot directory %s: %v", cfg.SnapshotPath, err)
	}

	// Discover peer nodes
	var allNodes map[string]string
	var err error
	for {
		allNodes, err = discoverNodes(cfg.ServiceName)
		if err == nil && len(allNodes) == 5 {
			log.Printf("Successfully discovered all 5 nodes: %v", allNodes)
			break
		}
		log.Printf("Failed to discover all nodes (found %d, need 5). Retrying... Error: %v", len(allNodes), err)
		time.Sleep(5 * time.Second)
	}

	// Identify self and peers
	localIPs, err := getLocalIPs()
	if err != nil {
		return nil, fmt.Errorf("could not get local IP addresses: %v", err)
	}

	nodeID, peers := identifySelfAndPeers(localIPs, allNodes)
	if nodeID == "" {
		return nil, fmt.Errorf("could not find self in discovered nodes. Local IPs: %v", localIPs)
	}
	log.Printf("Identified self as: %s", nodeID)
	log.Printf("Discovered peers: %v", peers)

	// Create and initialize the node
	node := newNode(nodeID, cfg.AdvertiseAddr, peers, store)
	savePath := fmt.Sprintf("%s/snapshot-%s.gob", cfg.SnapshotPath, cfg.Hostname)
	loadSnapshot(store, node, savePath)

	node.handleRecovery()
	if len(peers) > 0 {
		log.Println("Waiting for cluster synchronization...")
		node.waitForClusterSync()
	}

	return node, nil
}

func run(node *Node, store *kvStore, router *mux.Router, cfg *Config) error {
	go node.runHeartbeatSender()
	go node.runElectionLoop()

	savePath := fmt.Sprintf("%s/snapshot-%s.gob", cfg.SnapshotPath, cfg.Hostname)
	ticker := time.NewTicker(1 * time.Minute)
	go func() {
		for range ticker.C {
			snapshot(store, node, savePath)
		}
	}()
	defer ticker.Stop()

	srv := &http.Server{
		Addr:         node.SelfAddr,
		Handler:      router,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Channel to listen for OS signals
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	// Goroutine for graceful shutdown
	serverErrors := make(chan error, 1)
	go func() {
		<-quit
		log.Println("Shutting down... saving final snapshot")
		snapshot(store, node, savePath)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("Server forced to shutdown: %v", err)
		}
	}()

	log.Println("Server started on", node.SelfAddr)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		return err
	}

	return <-serverErrors
}
