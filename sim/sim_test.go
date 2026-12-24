package sim

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"gopherKV/raft"
)

func fast(nodes int, seed int64) Options {
	return Options{Nodes: nodes, Seed: seed, MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond}
}

func leader(s *Sim) string {
	name, term := "", int64(-1)
	for _, n := range s.Nodes() {
		if n.Up && n.Status.Role == raft.Leader && n.Status.Term > term {
			name, term = n.Status.ID, n.Status.Term
		}
	}
	return name
}

func write(t *testing.T, s *Sim, key string, value any) {
	t.Helper()
	for range 50 {
		if l := leader(s); l != "" && s.Propose(l, key, value) == nil {
			s.Advance(500 * time.Millisecond)
			return
		}
		s.Advance(100 * time.Millisecond)
	}
	t.Fatal("no leader")
}

func TestSameSeedSameRun(t *testing.T) {
	run := func(seed int64) []TimedEvent {
		o := fast(5, seed)
		o.DropRate, o.DuplicateRate = 0.1, 0.1
		s := New(o)
		s.Advance(time.Second)
		write(t, s, "k", "v")
		s.Crash(leader(s))
		s.Advance(2 * time.Second)
		return s.Events()
	}
	first := run(1)
	if len(first) == 0 || !reflect.DeepEqual(first, run(1)) {
		t.Fatal("same seed gave a different run")
	}
	if reflect.DeepEqual(first, run(2)) {
		t.Fatal("different seeds gave the same run")
	}
}

func TestMinorityCannotCommit(t *testing.T) {
	s := New(fast(5, 1))
	s.Advance(time.Second)
	write(t, s, "k", "before")

	old := leader(s)
	minority, majority := []string{old}, []string{}
	for _, n := range s.Nodes() {
		switch {
		case n.Status.ID == old:
		case len(minority) < 2:
			minority = append(minority, n.Status.ID)
		default:
			majority = append(majority, n.Status.ID)
		}
	}
	s.Partition(minority, majority)
	if err := s.Propose(old, "k", "minority"); err != nil {
		t.Fatal(err)
	}
	s.Advance(3 * time.Second)
	for _, n := range s.Nodes() {
		if n.Data["k"] != "before" {
			t.Fatalf("%s has k=%v", n.Status.ID, n.Data["k"])
		}
	}
	if l := leader(s); l == "" || l == old {
		t.Fatalf("majority did not elect a leader: %q", l)
	}
	write(t, s, "k", "majority")

	s.Heal()
	s.Advance(3 * time.Second)
	nodes := s.Nodes()
	for _, n := range nodes {
		if n.Data["k"] != "majority" || !reflect.DeepEqual(n.Log, nodes[0].Log) {
			t.Fatalf("%s did not converge: %v", n.Status.ID, n.Data)
		}
	}
	for _, e := range nodes[0].Log {
		if e.Value == "minority" {
			t.Fatal("minority write survived")
		}
	}
}

func TestCrashDropsMemoryNotDisk(t *testing.T) {
	s := New(fast(3, 1))
	s.Advance(time.Second)
	write(t, s, "k", "v")
	for _, n := range s.Nodes() {
		s.Crash(n.Status.ID)
	}
	if n := s.Nodes()[0]; n.Up || len(n.Data) != 0 {
		t.Fatalf("crashed node still running: %+v", n)
	}
	if err := s.Propose(s.Nodes()[0].Status.ID, "k", "x"); err == nil {
		t.Fatal("crashed node took a write")
	}
	for _, n := range s.Nodes() {
		s.Restart(n.Status.ID)
	}
	s.Advance(2 * time.Second)
	for _, n := range s.Nodes() {
		if n.Data["k"] != "v" {
			t.Fatalf("%s lost k", n.Status.ID)
		}
	}
}

// checker verifies Raft's safety rules after every action.
type checker struct {
	leaders   map[int64]string
	committed []raft.Entry
	seen      int
}

func (c *checker) check(s *Sim) error {
	events := s.EventsSince(c.seen)
	for _, e := range events {
		if e.Kind != raft.LeaderElected {
			continue
		}
		if other, ok := c.leaders[e.Term]; ok && other != e.Node {
			return fmt.Errorf("term %d has two leaders: %s and %s", e.Term, other, e.Node)
		}
		c.leaders[e.Term] = e.Node
	}
	c.seen += len(events)

	nodes := s.Nodes()
	for _, n := range nodes {
		if !n.Up {
			continue
		}
		for i := range n.Status.Commit {
			if i == int64(len(c.committed)) {
				c.committed = append(c.committed, n.Log[i])
			} else if c.committed[i] != n.Log[i] {
				return fmt.Errorf("%s changed committed entry %d: %v -> %v", n.Status.ID, i+1, c.committed[i], n.Log[i])
			}
		}
	}
	for i, a := range nodes {
		for _, b := range nodes[i+1:] {
			same := false
			for j := min(len(a.Log), len(b.Log)) - 1; j >= 0; j-- {
				equal := a.Log[j] == b.Log[j]
				if same && !equal {
					return fmt.Errorf("%s and %s agree after index %d but differ at it", a.Status.ID, b.Status.ID, j+1)
				}
				same = same || a.Log[j].Term == b.Log[j].Term
				if same && !equal {
					return fmt.Errorf("%s and %s hold different entries at index %d in one term", a.Status.ID, b.Status.ID, j+1)
				}
			}
		}
	}
	return nil
}

func torture(seed int64) error {
	r := rand.New(rand.NewSource(seed))
	size := 3 + 2*r.Intn(2)
	delay := time.Duration(5+r.Intn(60)) * time.Millisecond
	if r.Intn(3) == 0 {
		// Slower than an election, so replies can arrive in a later term.
		delay = time.Duration(200+r.Intn(300)) * time.Millisecond
	}
	s := New(Options{Nodes: size, Seed: seed, MinDelay: time.Millisecond, MaxDelay: delay, DropRate: r.Float64() * 0.2, DuplicateRate: r.Float64() * 0.2})
	c := &checker{leaders: map[int64]string{}}
	var ids []string
	for _, n := range s.Nodes() {
		ids = append(ids, n.Status.ID)
	}

	for i, end := 0, s.Now().Add(10*time.Second); s.Now().Before(end); i++ {
		id := ids[r.Intn(size)]
		switch p := r.Intn(100); {
		case p < 6:
			s.Crash(id)
		case p < 18:
			s.Restart(id)
		case p < 22:
			r.Shuffle(size, func(a, b int) { ids[a], ids[b] = ids[b], ids[a] })
			cut := 1 + r.Intn(size-1)
			s.Partition(ids[:cut], ids[cut:])
		case p < 27:
			s.Heal()
		case p < 60:
			for _, n := range ids {
				s.Propose(n, fmt.Sprint("k", r.Intn(4)), i)
			}
		}
		s.Advance(time.Duration(1+r.Intn(60)) * time.Millisecond)
		if err := c.check(s); err != nil {
			return err
		}
	}

	s.Heal()
	s.SetNetwork(time.Millisecond, 10*time.Millisecond, 0, 0)
	for _, id := range ids {
		s.Restart(id)
	}
	s.Advance(5 * time.Second)
	if err := c.check(s); err != nil {
		return err
	}
	l := leader(s)
	if l == "" {
		return fmt.Errorf("no leader after healing")
	}
	if err := s.Propose(l, "final", seed); err != nil {
		return err
	}
	s.Advance(time.Second)
	nodes := s.Nodes()
	for _, n := range nodes {
		if n.Data["final"] != seed || !reflect.DeepEqual(n.Data, nodes[0].Data) {
			return fmt.Errorf("%s did not converge: %v vs %v", n.Status.ID, n.Data, nodes[0].Data)
		}
	}
	return c.check(s)
}

func TestRandomFailuresKeepSafety(t *testing.T) {
	const groups = 8
	seeds := 2000
	if testing.Short() {
		seeds = 200
	}
	for g := range groups {
		t.Run(fmt.Sprint("group", g), func(t *testing.T) {
			t.Parallel()
			for seed := g; seed < seeds; seed += groups {
				if err := torture(int64(seed)); err != nil {
					t.Fatalf("seed %d: %v", seed, err)
				}
			}
		})
	}
}
