package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"gopherKV/raft"
)

func TestWALReplaysVotesEntriesAndTruncations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	w, _, err := openWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	one, two, three := put(1, 1, "a", "1"), put(2, 1, "b", "2"), put(2, 2, "b", "3")
	if err := w.Save(
		raft.Record{Type: raft.RecordVote, Term: 2, Vote: "b"},
		raft.Record{Type: raft.RecordEntry, Entry: &one},
		raft.Record{Type: raft.RecordEntry, Entry: &two},
		raft.Record{Type: raft.RecordTruncate, Index: 2},
		raft.Record{Type: raft.RecordEntry, Entry: &three},
	); err != nil {
		t.Fatal(err)
	}

	_, state, err := openWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if state.Term != 2 || state.VotedFor != "b" || len(state.Log) != 2 || state.Log[1].Value != "3" {
		t.Fatalf("bad replay: %+v", state)
	}
}

func TestWALDropsTornTailAndKeepsAppending(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	w, _, _ := openWAL(path)
	one, two := put(1, 1, "a", "1"), put(2, 1, "b", "2")
	if err := w.Save(raft.Record{Type: raft.RecordEntry, Entry: &one}); err != nil {
		t.Fatal(err)
	}
	w.file.WriteString(`{"type":"entry","entry":{"ind`)

	w, state, err := openWAL(path)
	if err != nil || len(state.Log) != 1 {
		t.Fatalf("torn tail: log=%d err=%v", len(state.Log), err)
	}
	if err := w.Save(raft.Record{Type: raft.RecordEntry, Entry: &two}); err != nil {
		t.Fatal(err)
	}
	if _, state, err = openWAL(path); err != nil || len(state.Log) != 2 {
		t.Fatalf("append after torn tail: log=%d err=%v", len(state.Log), err)
	}
}

func TestWALRejectsCorruptionBeforeTheTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	os.WriteFile(path, []byte("garbage\n{\"type\":\"vote\",\"term\":1}\n"), 0644)
	if _, _, err := openWAL(path); err == nil {
		t.Fatal("opened a corrupt log")
	}
}

func TestOpensStateFromPreviousVersion(t *testing.T) {
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS("testdata")); err != nil {
		t.Fatal(err)
	}
	n := newNode("a", "", map[string]string{"b": "b:1", "c": "c:1"}, &kvStore{data: map[string]interface{}{}})
	if err := n.restore(filepath.Join(dir, "raft-old.wal"), filepath.Join(dir, "snapshot-old.json")); err != nil {
		t.Fatal(err)
	}

	if s := n.status(); s.Term != 2 || s.VotedFor != "c" || s.Commit != 4 {
		t.Fatalf("status %+v", s)
	}
	if want := map[string]interface{}{"user": map[string]interface{}{"n": 1.5}}; !reflect.DeepEqual(n.store.data, want) {
		t.Fatalf("data %v", n.store.data)
	}
	var got []string
	for _, e := range n.raft.Log() {
		got = append(got, e.Operation+" "+e.Key)
	}
	if want := []string{"NOOP ", "PUT city", "PUT user", "DELETE city", "NOOP ", "PUT city"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("log %q", got)
	}
}
