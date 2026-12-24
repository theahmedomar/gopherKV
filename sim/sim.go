// Package sim runs a Raft cluster on a simulated network and clock. The same
// options and actions always replay the same run.
package sim

import (
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"time"

	"gopherKV/raft"
)

const tick = time.Millisecond

type Options struct {
	Nodes              int
	Seed               int64
	MinDelay, MaxDelay time.Duration
	DropRate           float64
	DuplicateRate      float64
}

type NodeView struct {
	Status raft.Status
	Log    []raft.Entry
	Data   map[string]any
	Up     bool
}

type Flight struct {
	Message   raft.Message
	SentAt    time.Time
	ArrivesAt time.Time
}

type TimedEvent struct {
	At time.Time
	raft.Event
}

type disk struct {
	state raft.State
}

func (d *disk) Save(records ...raft.Record) error {
	for _, rec := range records {
		if err := d.state.Replay(rec); err != nil {
			return err
		}
	}
	return nil
}

type node struct {
	id    string
	peers []string
	disk  disk
	raft  *raft.Raft // nil while crashed
	data  map[string]any
	group int
}

type Sim struct {
	opts   Options
	rand   *rand.Rand
	now    time.Time
	nodes  []*node
	flying []Flight // ordered by arrival, then by send order
	events []TimedEvent
}

func New(opts Options) *Sim {
	s := &Sim{opts: opts, rand: rand.New(rand.NewSource(opts.Seed)), now: time.Unix(0, 0).UTC()}
	ids := make([]string, opts.Nodes)
	for i := range ids {
		ids[i] = fmt.Sprintf("node-%d", i+1)
	}
	for i, id := range ids {
		s.nodes = append(s.nodes, &node{id: id, peers: slices.Delete(slices.Clone(ids), i, i+1)})
		s.Restart(id)
	}
	return s
}

func (s *Sim) Now() time.Time { return s.now }

// SetNetwork changes conditions for messages sent from now on.
func (s *Sim) SetNetwork(minDelay, maxDelay time.Duration, dropRate, duplicateRate float64) {
	s.opts.MinDelay, s.opts.MaxDelay = minDelay, maxDelay
	s.opts.DropRate, s.opts.DuplicateRate = dropRate, duplicateRate
}

// Advance moves virtual time forward, delivering messages and ticking nodes.
func (s *Sim) Advance(d time.Duration) {
	for end := s.now.Add(d); s.now.Before(end); {
		s.now = s.now.Add(tick)
		for len(s.flying) > 0 && !s.flying[0].ArrivesAt.After(s.now) {
			m := s.flying[0].Message
			s.flying = s.flying[1:]
			if to := s.node(m.To); to.raft != nil && to.group == s.node(m.From).group {
				out, err := to.raft.Step(s.now, m)
				s.handle(to, out, err)
			}
		}
		for _, n := range s.nodes {
			if n.raft != nil {
				out, err := n.raft.Tick(s.now)
				s.handle(n, out, err)
			}
		}
	}
}

func (s *Sim) Propose(id, key string, value any) error {
	n := s.node(id)
	if n == nil || n.raft == nil {
		return fmt.Errorf("%s is down", id)
	}
	_, out, err := n.raft.Propose(s.now, "PUT", key, value)
	if err != nil {
		return err
	}
	s.handle(n, out, nil)
	return nil
}

// Crash loses the node's memory but not what it saved. Messages it already
// sent still arrive.
func (s *Sim) Crash(id string) {
	n := s.node(id)
	if n == nil || n.raft == nil {
		return
	}
	n.raft, n.data = nil, nil
}

func (s *Sim) Restart(id string) {
	n := s.node(id)
	if n == nil || n.raft != nil {
		return
	}
	n.data = make(map[string]any)
	n.raft = raft.New(raft.Config{
		ID:      n.id,
		Peers:   n.peers,
		Storage: &n.disk,
		Rand:    rand.New(rand.NewSource(s.rand.Int63())),
	}, n.disk.state, s.now)
}

// Partition cuts the network into groups. Unlisted nodes form one more group.
func (s *Sim) Partition(groups ...[]string) {
	for _, n := range s.nodes {
		n.group = slices.IndexFunc(groups, func(g []string) bool { return slices.Contains(g, n.id) })
	}
}

func (s *Sim) Heal() { s.Partition() }

func (s *Sim) Nodes() []NodeView {
	views := make([]NodeView, len(s.nodes))
	for i, n := range s.nodes {
		if n.raft == nil {
			saved := n.disk.state
			views[i] = NodeView{
				Status: raft.Status{ID: n.id, Term: saved.Term, VotedFor: saved.VotedFor, LastIndex: int64(len(saved.Log))},
				Log:    slices.Clone(saved.Log),
			}
			continue
		}
		views[i] = NodeView{Status: n.raft.Status(), Log: n.raft.Log(), Data: maps.Clone(n.data), Up: true}
	}
	return views
}

func (s *Sim) InFlight() []Flight { return slices.Clone(s.flying) }

func (s *Sim) Events() []TimedEvent { return s.EventsSince(0) }

// EventsSince skips the first n events.
func (s *Sim) EventsSince(n int) []TimedEvent { return slices.Clone(s.events[n:]) }

func (s *Sim) node(id string) *node {
	for _, n := range s.nodes {
		if n.id == id {
			return n
		}
	}
	return nil
}

func (s *Sim) handle(n *node, out raft.Output, err error) {
	if err != nil {
		panic(fmt.Sprintf("sim: %s: %v", n.id, err))
	}
	for _, e := range out.Events {
		s.events = append(s.events, TimedEvent{At: s.now, Event: e})
	}
	for _, e := range out.Committed {
		if e.Operation == "PUT" {
			n.data[e.Key] = e.Value
		}
	}
	for _, m := range out.Messages {
		if s.rand.Float64() >= s.opts.DropRate {
			s.launch(m)
		}
		if s.rand.Float64() < s.opts.DuplicateRate {
			s.launch(m)
		}
	}
}

func (s *Sim) launch(m raft.Message) {
	delay := s.opts.MinDelay + time.Duration(s.rand.Int63n(int64(s.opts.MaxDelay-s.opts.MinDelay)+1))
	f := Flight{Message: m, SentAt: s.now, ArrivesAt: s.now.Add(delay)}
	at := len(s.flying)
	for at > 0 && s.flying[at-1].ArrivesAt.After(f.ArrivesAt) {
		at--
	}
	s.flying = slices.Insert(s.flying, at, f)
}
