package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
)

type snapshotState struct {
	LastApplied int64                  `json:"last_applied"`
	Data        map[string]interface{} `json:"data"`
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

func saveSnapshot(node *Node, path string) error {
	node.mu.RLock()
	node.store.mu.RLock()
	state := snapshotState{
		LastApplied: node.lastApplied,
		Data:        maps.Clone(node.store.data),
	}
	node.store.mu.RUnlock()
	node.mu.RUnlock()

	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := writeSynced(tmp, raw); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func writeSynced(path string, raw []byte) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err := file.Write(raw); err != nil {
		return err
	}
	return file.Sync()
}

func (n *Node) restore(walPath, snapshotPath string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	wal, state, err := openWAL(walPath)
	if err != nil {
		return err
	}
	n.wal = wal
	n.log = state.log
	n.election.currentTerm = state.term
	n.election.votedFor = state.votedFor

	raw, err := os.ReadFile(snapshotPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var snap snapshotState
	if err := json.Unmarshal(raw, &snap); err != nil {
		return fmt.Errorf("%s: %w", snapshotPath, err)
	}
	if snap.LastApplied > int64(len(n.log)) {
		return fmt.Errorf("%s is ahead of the log (%d > %d)", snapshotPath, snap.LastApplied, len(n.log))
	}

	n.store.mu.Lock()
	n.store.data = snap.Data
	n.store.mu.Unlock()
	n.commitIndex = snap.LastApplied
	n.lastApplied = snap.LastApplied
	return nil
}
