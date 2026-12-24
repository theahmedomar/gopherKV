package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/gorilla/mux"
)

type Config struct {
	SnapshotPath string
	NodeID       string
	SelfAddr     string
	Peers        map[string]string
}

func (c *Config) stateFile(format string) string {
	return filepath.Join(c.SnapshotPath, fmt.Sprintf(format, c.NodeID))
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
	cfg := &Config{NodeID: os.Getenv("NODE_ID")}
	flag.StringVar(&cfg.SnapshotPath, "path", getEnv("SNAPSHOT_PATH", "./"), "path to the directory containing the log and snapshots")
	flag.Parse()

	var err error
	cfg.SelfAddr, cfg.Peers, err = parseMembers(cfg.NodeID, os.Getenv("PEERS"))
	return cfg, err
}

func setupNode(cfg *Config, store *kvStore) (*Node, error) {
	if err := os.MkdirAll(cfg.SnapshotPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create snapshot directory %s: %v", cfg.SnapshotPath, err)
	}

	node := newNode(cfg.NodeID, cfg.SelfAddr, cfg.Peers, store)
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

	_, port, err := net.SplitHostPort(node.SelfAddr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Addr:         ":" + port,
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
