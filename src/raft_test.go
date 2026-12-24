package main

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"
)

func testNode(t *testing.T) *Node {
	t.Helper()
	n := newNode("a", "", map[string]string{"b": "127.0.0.1:1", "c": "127.0.0.1:1"},
		&kvStore{data: map[string]interface{}{}})
	dir := t.TempDir()
	if err := n.restore(dir+"/raft.wal", dir+"/snapshot.json"); err != nil {
		t.Fatal(err)
	}
	return n
}

func post(t *testing.T, n *Node, path string, body, out interface{}) {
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

func put(index, term int64, key string, value interface{}) LogEntry {
	return LogEntry{Index: index, Term: term, Operation: "PUT", Key: key, Value: value}
}

func TestRejectedAppendReleasesLock(t *testing.T) {
	t.Run("log mismatch", func(t *testing.T) {
		n := testNode(t)
		req := AppendEntriesRequest{Term: 1, LeaderID: "b", PrevLogIndex: 5, PrevLogTerm: 1}
		post(t, n, "/append-entries", req, nil)
		post(t, n, "/append-entries", req, nil)
	})
	t.Run("stale term", func(t *testing.T) {
		n := testNode(t)
		n.election.currentTerm = 3
		req := AppendEntriesRequest{Term: 1, LeaderID: "b"}
		post(t, n, "/append-entries", req, nil)
		post(t, n, "/append-entries", req, nil)
	})
}

func TestStepDownInSameTermKeepsVote(t *testing.T) {
	n := testNode(t)
	n.election.currentTerm = 2
	n.election.votedFor = "a"
	n.stepDown(2)
	var resp VoteResponse
	post(t, n, "/vote", VoteRequest{Term: 2, CandidateID: "b", LastLogIndex: 9, LastLogTerm: 2}, &resp)
	if resp.VoteGranted {
		t.Fatal("voted twice in term 2")
	}
}

func TestCommitIsBoundedByVerifiedEntries(t *testing.T) {
	n := testNode(t)
	n.election.currentTerm = 1
	n.log = []LogEntry{put(1, 1, "x", "good"), put(2, 1, "x", "divergent")}
	post(t, n, "/append-entries", AppendEntriesRequest{Term: 2, LeaderID: "b", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 2}, nil)
	if got := n.store.data["x"]; got != "good" {
		t.Fatalf("applied unverified entry: x=%v", got)
	}
}
