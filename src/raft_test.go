package main

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gopherKV/raft"
)

func testNode(t *testing.T, saved ...raft.Record) *Node {
	t.Helper()
	n := newNode("a", "", map[string]string{"b": "127.0.0.1:1", "c": "127.0.0.1:1"},
		&kvStore{data: map[string]interface{}{}})
	dir := t.TempDir()
	w, _, err := openWAL(dir + "/raft.wal")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Save(saved...); err != nil {
		t.Fatal(err)
	}
	if err := n.restore(dir+"/raft.wal", dir+"/snapshot.json"); err != nil {
		t.Fatal(err)
	}
	return n
}

func request(t *testing.T, n *Node, path string, body, out interface{}) {
	t.Helper()
	b, _ := json.Marshal(body)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		createRouter(n).ServeHTTP(w, httptest.NewRequest("POST", path, bytes.NewReader(b)))
		done <- w
	}()
	select {
	case w := <-done:
		if out != nil {
			if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
				t.Fatalf("%s: %v", path, err)
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("%s hung: node lock is held", path)
	}
}

func term(term int64) raft.Record {
	return raft.Record{Type: raft.RecordVote, Term: term}
}

func put(index, term int64, key string, value interface{}) raft.Entry {
	return raft.Entry{Index: index, Term: term, Operation: "PUT", Key: key, Value: value}
}

func TestRejectedAppendReleasesLock(t *testing.T) {
	t.Run("log mismatch", func(t *testing.T) {
		n := testNode(t)
		req := raft.AppendRequest{Term: 1, LeaderID: "b", PrevLogIndex: 5, PrevLogTerm: 1}
		request(t, n, "/append-entries", req, nil)
		request(t, n, "/append-entries", req, nil)
	})
	t.Run("stale term", func(t *testing.T) {
		n := testNode(t, term(3))
		req := raft.AppendRequest{Term: 1, LeaderID: "b"}
		request(t, n, "/append-entries", req, nil)
		request(t, n, "/append-entries", req, nil)
	})
}

func TestCommitIsBoundedByVerifiedEntries(t *testing.T) {
	good, divergent := put(1, 1, "x", "good"), put(2, 1, "x", "divergent")
	n := testNode(t, term(1), raft.Record{Type: raft.RecordEntry, Entry: &good}, raft.Record{Type: raft.RecordEntry, Entry: &divergent})
	request(t, n, "/append-entries", raft.AppendRequest{Term: 2, LeaderID: "b", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 2}, nil)
	if got := n.store.data["x"]; got != "good" {
		t.Fatalf("applied unverified entry: x=%v", got)
	}
}

func TestInvalidRaftMessagesChangeNothing(t *testing.T) {
	appends := map[string]raft.AppendRequest{
		"unknown leader":       {Term: 9, LeaderID: "x"},
		"negative prev index":  {Term: 9, LeaderID: "b", PrevLogIndex: -1},
		"zero entry index":     {Term: 9, LeaderID: "b", Entries: []raft.Entry{put(0, 9, "x", "bad")}},
		"gap in entries":       {Term: 9, LeaderID: "b", Entries: []raft.Entry{put(1, 1, "x", "good"), put(3, 9, "x", "bad")}},
		"overwrites committed": {Term: 1, LeaderID: "b", Entries: []raft.Entry{put(1, 9, "x", "bad")}},
	}
	for name, req := range appends {
		t.Run(name, func(t *testing.T) {
			n := testNode(t)
			request(t, n, "/append-entries", raft.AppendRequest{Term: 1, LeaderID: "b", Entries: []raft.Entry{put(1, 1, "x", "good")}, LeaderCommit: 1}, nil)
			request(t, n, "/append-entries", req, nil)
			if log := n.raft.Log(); n.status().Term != 1 || len(log) != 1 || log[0].Value != "good" {
				t.Fatalf("state changed: term=%d log=%v", n.status().Term, log)
			}
		})
	}
	t.Run("unknown candidate", func(t *testing.T) {
		n := testNode(t)
		request(t, n, "/vote", raft.VoteRequest{Term: 9, CandidateID: "x"}, nil)
		if n.status().Term != 0 || n.status().VotedFor != "" {
			t.Fatal("state changed")
		}
	})
}

func TestDeeplyNestedValueIsRejected(t *testing.T) {
	n := testNode(t)
	n.mu.Lock()
	n.handle(n.raft.Tick(time.Now().Add(time.Second)))
	n.mu.Unlock()
	if _, err := n.step(raft.Message{From: "b", To: "a", VoteResponse: &raft.VoteResponse{Term: 1, VoteGranted: true, VoterID: "b"}}); err != nil || !n.isLeader() {
		t.Fatalf("not leading: %v", err)
	}
	before := len(n.raft.Log())
	body := `{"value":` + strings.Repeat("[", 9999) + strings.Repeat("]", 9999) + `}`
	w := httptest.NewRecorder()
	createRouter(n).ServeHTTP(w, httptest.NewRequest("PUT", "/put/k", strings.NewReader(body)))
	if w.Code != 400 || len(n.raft.Log()) != before {
		_, _, err := openWAL(n.wal.file.Name())
		t.Fatalf("status=%d entries=%d, reopening the WAL: %v", w.Code, len(n.raft.Log()), err)
	}
}
