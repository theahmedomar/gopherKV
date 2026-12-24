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
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/gorilla/mux"
)

type Config struct {
	SnapshotPath  string
	AdvertiseAddr string
	ServiceName   string
	Hostname      string
	ClusterSize   int
}

func (c *Config) stateFile(format string) string {
	return filepath.Join(c.SnapshotPath, fmt.Sprintf(format, c.Hostname))
}

func main() {
	cfg, err := initConfig()
	if err != nil {
		log.Fatalf("Configuration error: %v", err)
	}

	store := &kvStore{data: make(map[string]interface{})}
	node, err := setupNode(cfg, store)
	if err != nil {
		log.Fatalf("Failed to set up node: %v", err)
	}

	router := createRouter(node)

	if err := run(node, router, cfg); err != nil {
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

	cfg.ClusterSize, err = parseClusterSize(getEnv("CLUSTER_SIZE", "5"))
	if err != nil {
		return nil, err
	}

	return cfg, nil
}

func parseClusterSize(value string) (int, error) {
	size, err := strconv.Atoi(value)
	if err != nil || size < 3 {
		return 0, fmt.Errorf("CLUSTER_SIZE must be an integer of at least 3, got %q", value)
	}
	return size, nil
}

func setupNode(cfg *Config, store *kvStore) (*Node, error) {
	if err := os.MkdirAll(cfg.SnapshotPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create snapshot directory %s: %v", cfg.SnapshotPath, err)
	}

	var allNodes map[string]string
	var err error
	for {
		allNodes, err = discoverNodes(cfg.ServiceName)
		if err == nil && len(allNodes) == cfg.ClusterSize {
			log.Printf("Successfully discovered all %d nodes: %v", cfg.ClusterSize, allNodes)
			break
		}
		log.Printf("Failed to discover all nodes (found %d, need %d). Retrying... Error: %v", len(allNodes), cfg.ClusterSize, err)
		time.Sleep(5 * time.Second)
	}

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

	node := newNode(nodeID, cfg.AdvertiseAddr, peers, store)
	if err := node.restore(cfg.stateFile("raft-%s.wal"), cfg.stateFile("snapshot-%s.json")); err != nil {
		return nil, fmt.Errorf("could not restore state: %w", err)
	}

	node.handleRecovery()
	return node, nil
}

func run(node *Node, router *mux.Router, cfg *Config) error {
	go node.runHeartbeatSender()
	go node.runElectionLoop()

	takeSnapshot := func() {
		if err := saveSnapshot(node, cfg.stateFile("snapshot-%s.json")); err != nil {
			log.Printf("Failed to save snapshot: %v", err)
		}
	}
	ticker := time.NewTicker(1 * time.Minute)
	go func() {
		for range ticker.C {
			takeSnapshot()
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

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	serverErrors := make(chan error, 1)
	go func() {
		<-quit
		log.Println("Shutting down...")
		close(node.stopChan)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err := srv.Shutdown(ctx)
		takeSnapshot()
		serverErrors <- err
	}()

	log.Println("Server started on", node.ID)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		return err
	}

	return <-serverErrors
}
