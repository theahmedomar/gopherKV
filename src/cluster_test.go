package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

type cluster struct {
	t     *testing.T
	addrs []string
	dirs  []string
	nodes []*Node
	srvs  []*http.Server
}

func newCluster(t *testing.T, size int) *cluster {
	c := &cluster{t: t, addrs: make([]string, size), dirs: make([]string, size), nodes: make([]*Node, size), srvs: make([]*http.Server, size)}
	listeners := make([]net.Listener, size)
	for i := range size {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i], c.addrs[i], c.dirs[i] = l, l.Addr().String(), t.TempDir()
	}
	for i := range size {
		c.start(i, listeners[i])
	}
	t.Cleanup(func() {
		for i := range size {
			if c.nodes[i] != nil {
				c.crash(i)
			}
		}
	})
	return c
}

func (c *cluster) start(i int, l net.Listener) {
	c.t.Helper()
	if l == nil {
		var err error
		if l, err = net.Listen("tcp", c.addrs[i]); err != nil {
			c.t.Fatal(err)
		}
	}
	peers := map[string]string{}
	for j, addr := range c.addrs {
		if j != i {
			peers[addr] = addr
		}
	}
	n := newNode(c.addrs[i], c.addrs[i], peers, &kvStore{data: map[string]interface{}{}})
	if err := n.restore(filepath.Join(c.dirs[i], "raft.wal"), filepath.Join(c.dirs[i], "snapshot.json")); err != nil {
		c.t.Fatal(err)
	}
	n.handleRecovery()
	c.nodes[i], c.srvs[i] = n, &http.Server{Handler: createRouter(n)}
	go c.srvs[i].Serve(l)
	go n.runHeartbeatSender()
	go n.runElectionLoop()
}

// crash keeps only what was on disk at this instant; anything the old node
// still writes goes to the abandoned directory.
func (c *cluster) crash(i int) {
	c.t.Helper()
	n := c.nodes[i]
	dir := c.t.TempDir()
	n.mu.Lock()
	if err := os.CopyFS(filepath.Join(dir, "state"), os.DirFS(c.dirs[i])); err != nil {
		c.t.Error(err)
	}
	n.mu.Unlock()
	c.dirs[i] = filepath.Join(dir, "state")
	close(n.stopChan)
	c.srvs[i].Close()
	c.nodes[i] = nil
}

func (c *cluster) eventually(what string, ok func() bool) {
	c.t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	c.t.Fatalf("timed out: %s", what)
}

func (c *cluster) leader() int {
	c.t.Helper()
	leader := -1
	c.eventually("leader elected", func() bool {
		for i, n := range c.nodes {
			if n != nil && n.isLeader() {
				leader = i
				return true
			}
		}
		return false
	})
	return leader
}

func (c *cluster) put(key, value string) {
	c.t.Helper()
	c.eventually("write "+key, func() bool {
		return c.nodes[c.leader()].appendAndReplicate(opPut, key, value) == nil
	})
}

func (c *cluster) expect(i int, key, value string) {
	c.t.Helper()
	c.eventually(fmt.Sprintf("node %d has %s=%s", i, key, value), func() bool {
		s := c.nodes[i].store
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.data[key] == value
	})
}

func TestClusterSurvivesFailures(t *testing.T) {
	for _, size := range []int{3, 5, 7} {
		t.Run(fmt.Sprintf("N=%d", size), func(t *testing.T) {
			c := newCluster(t, size)
			c.put("before", "1")

			var down []int
			for range (size - 1) / 2 {
				i := c.leader()
				c.crash(i)
				down = append(down, i)
				c.put(fmt.Sprintf("after-%d", len(down)), "2")
			}
			for _, i := range down {
				c.start(i, nil)
			}
			for i := range size {
				c.expect(i, "before", "1")
				c.expect(i, fmt.Sprintf("after-%d", len(down)), "2")
			}

			for i := range size {
				c.crash(i)
			}
			for i := range size {
				c.start(i, nil)
			}
			for i := range size {
				c.expect(i, "before", "1")
				c.expect(i, fmt.Sprintf("after-%d", len(down)), "2")
			}
		})
	}
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 3)
	c.put("k", "committed")
	leader := c.leader()
	for i := range c.nodes {
		if i != leader {
			c.crash(i)
		}
	}
	n := c.nodes[leader]
	if err := n.appendAndReplicate(opPut, "k", "lost"); err == nil {
		t.Fatal("write acknowledged by a minority")
	}
	c.expect(leader, "k", "committed")
}

func TestLeaderStaysStableWithDeadPeer(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()

	// Accepts connections but never answers, like a hung node.
	dead := (leader + 1) % 3
	c.crash(dead)
	l, err := net.Listen("tcp", c.addrs[dead])
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	c.put("k", "v")
	leader = c.leader()
	n := c.nodes[leader]
	n.mu.RLock()
	term := n.election.currentTerm
	n.mu.RUnlock()
	time.Sleep(3 * time.Second)
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.election.state != Leader || n.election.currentTerm != term {
		t.Fatalf("leadership churned: term %d -> %d", term, n.election.currentTerm)
	}
}

func TestSnapshotRestoresWithoutReplay(t *testing.T) {
	c := newCluster(t, 3)
	c.put("obj", "x")
	i := c.leader()
	if err := saveSnapshot(c.nodes[i], filepath.Join(c.dirs[i], "snapshot.json")); err != nil {
		t.Fatal(err)
	}
	c.put("obj", "y")
	c.crash(i)
	c.start(i, nil)
	c.expect(i, "obj", "y")
}
