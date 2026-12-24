package main

import (
	"maps"
	"testing"

	"gopherKV/raft"
)

func TestParseMembers(t *testing.T) {
	self, peers, err := parseMembers("b", "a:1, b:2,c:3")
	if err != nil {
		t.Fatal(err)
	}
	if self != "b:2" || !maps.Equal(peers, map[string]string{"a": "a:1", "c": "c:3"}) {
		t.Fatalf("self=%q peers=%v", self, peers)
	}

	for name, tc := range map[string]struct{ id, list string }{
		"empty":        {"a", ""},
		"missing port": {"a", "a,b:1,c:1"},
		"duplicate":    {"a", "a:1,b:1,b:2,c:1"},
		"too few":      {"a", "a:1,b:1"},
		"self missing": {"d", "a:1,b:1,c:1"},
		"no node id":   {"", "a:1,b:1,c:1"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := parseMembers(tc.id, tc.list); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}

func TestSetupRestoresByNodeIDWithPeersDown(t *testing.T) {
	cfg := &Config{
		SnapshotPath: t.TempDir(),
		NodeID:       "a",
		SelfAddr:     "a:1",
		Peers:        map[string]string{"b": "127.0.0.1:1", "c": "127.0.0.1:1"},
	}
	start := func() *Node {
		n, err := setupNode(cfg, &kvStore{data: map[string]interface{}{}})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	n := start()
	entry := put(1, 4, "k", "v")
	if err := n.wal.Save(term(4), raft.Record{Type: raft.RecordEntry, Entry: &entry}); err != nil {
		t.Fatal(err)
	}

	n = start()
	if log := n.raft.Log(); n.status().Term != 4 || len(log) != 1 || log[0].Key != "k" {
		t.Fatalf("state lost: term=%d log=%v", n.status().Term, log)
	}
}
