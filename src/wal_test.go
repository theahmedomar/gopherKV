package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWALReplaysVotesEntriesAndTruncations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	w, _, err := openWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	one, two, three := put(1, 1, "a", "1"), put(2, 1, "b", "2"), put(2, 2, "b", "3")
	if err := w.append(
		walRecord{Type: recordVote, Term: 2, Vote: "b"},
		walRecord{Type: recordEntry, Entry: &one},
		walRecord{Type: recordEntry, Entry: &two},
		walRecord{Type: recordTruncate, Index: 2},
		walRecord{Type: recordEntry, Entry: &three},
	); err != nil {
		t.Fatal(err)
	}

	_, state, err := openWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if state.term != 2 || state.votedFor != "b" || len(state.log) != 2 || state.log[1].Value != "3" {
		t.Fatalf("bad replay: %+v", state)
	}
}

func TestWALDropsTornTailAndKeepsAppending(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	w, _, _ := openWAL(path)
	one, two := put(1, 1, "a", "1"), put(2, 1, "b", "2")
	if err := w.append(walRecord{Type: recordEntry, Entry: &one}); err != nil {
		t.Fatal(err)
	}
	w.file.WriteString(`{"type":"entry","entry":{"ind`)

	w, state, err := openWAL(path)
	if err != nil || len(state.log) != 1 {
		t.Fatalf("torn tail: log=%d err=%v", len(state.log), err)
	}
	if err := w.append(walRecord{Type: recordEntry, Entry: &two}); err != nil {
		t.Fatal(err)
	}
	if _, state, err = openWAL(path); err != nil || len(state.log) != 2 {
		t.Fatalf("append after torn tail: log=%d err=%v", len(state.log), err)
	}
}

func TestWALRejectsCorruptionBeforeTheTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	os.WriteFile(path, []byte("garbage\n{\"type\":\"vote\",\"term\":1}\n"), 0644)
	if _, _, err := openWAL(path); err == nil {
		t.Fatal("opened a corrupt log")
	}
}

func TestParseClusterSize(t *testing.T) {
	for value, ok := range map[string]bool{"3": true, "5": true, "7": true, "2": false, "0": false, "x": false} {
		if _, err := parseClusterSize(value); (err == nil) != ok {
			t.Errorf("CLUSTER_SIZE=%s: err=%v", value, err)
		}
	}
}
