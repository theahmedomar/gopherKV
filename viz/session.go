// Package viz drives a simulated cluster for the browser page.
package viz

import (
	"time"

	"gopherKV/raft"
	"gopherKV/sim"
)

type action struct {
	at time.Duration
	do func(*sim.Sim)
}

// Session remembers every action, so any earlier moment can be rebuilt.
type Session struct {
	opts    sim.Options
	sim     *sim.Sim
	start   time.Time
	actions []action
	seen    int
}

func NewSession(nodes int, seed int64) *Session {
	s := &Session{opts: sim.Options{
		Nodes:    nodes,
		Seed:     seed,
		MinDelay: 14 * time.Millisecond,
		MaxDelay: 26 * time.Millisecond,
	}}
	s.reset()
	return s
}

func (s *Session) reset() {
	s.sim = sim.New(s.opts)
	s.start = s.sim.Now()
	s.seen = 0
}

func (s *Session) elapsed() time.Duration { return s.sim.Now().Sub(s.start) }

func (s *Session) Advance(d time.Duration) { s.sim.Advance(d) }

func (s *Session) record(do func(*sim.Sim)) {
	s.actions = append(s.actions, action{at: s.elapsed(), do: do})
	do(s.sim)
}

func (s *Session) Crash(id string)   { s.record(func(c *sim.Sim) { c.Crash(id) }) }
func (s *Session) Restart(id string) { s.record(func(c *sim.Sim) { c.Restart(id) }) }
func (s *Session) Heal()             { s.record(func(c *sim.Sim) { c.Heal() }) }

func (s *Session) Partition(groups ...[]string) {
	s.record(func(c *sim.Sim) { c.Partition(groups...) })
}

func (s *Session) Propose(id, key string, value any) error {
	if err := s.sim.Propose(id, key, value); err != nil {
		return err
	}
	at := s.elapsed()
	s.actions = append(s.actions, action{at: at, do: func(c *sim.Sim) { c.Propose(id, key, value) }})
	return nil
}

// Rewind goes back to a moment and forgets everything after it.
func (s *Session) Rewind(to time.Duration) {
	to = min(max(to, 0), s.elapsed())
	s.reset()
	kept := 0
	for _, a := range s.actions {
		if a.at > to {
			break
		}
		s.sim.Advance(a.at - s.elapsed())
		a.do(s.sim)
		kept++
	}
	s.actions = s.actions[:kept]
	s.sim.Advance(to - s.elapsed())
	s.seen = len(s.sim.Events())
}

type View struct {
	Now     float64  `json:"now"` // milliseconds
	Nodes   []Node   `json:"nodes"`
	Flights []Flight `json:"flights"`
	Events  []Event  `json:"events"` // since the last View
}

type Node struct {
	ID       string  `json:"id"`
	Up       bool    `json:"up"`
	Role     string  `json:"role"`
	Term     int64   `json:"term"`
	Leader   string  `json:"leader"`
	Commit   int64   `json:"commit"`
	Heard    float64 `json:"heard"`
	StandsAt float64 `json:"standsAt"`
	Log      []Entry `json:"log"`
}

type Entry struct {
	Term  int64  `json:"term"`
	Key   string `json:"key"` // empty for the entry a new leader writes
	Value any    `json:"value"`
}

type Flight struct {
	From    string  `json:"from"`
	To      string  `json:"to"`
	Kind    string  `json:"kind"`
	Term    int64   `json:"term"`
	Entries int     `json:"entries"`
	Sent    float64 `json:"sent"`
	Arrives float64 `json:"arrives"`
}

type Event struct {
	At     float64 `json:"at"`
	Kind   string  `json:"kind"`
	Node   string  `json:"node"`
	Peer   string  `json:"peer"`
	Term   int64   `json:"term"`
	Index  int64   `json:"index"`
	Reason string  `json:"reason"`
}

func (s *Session) View() View {
	ms := func(t time.Time) float64 { return float64(t.Sub(s.start)) / float64(time.Millisecond) }

	v := View{Now: ms(s.sim.Now()), Nodes: []Node{}, Flights: []Flight{}, Events: []Event{}}
	for _, n := range s.sim.Nodes() {
		node := Node{
			ID:       n.Status.ID,
			Up:       n.Up,
			Role:     n.Status.Role.String(),
			Term:     n.Status.Term,
			Leader:   n.Status.LeaderID,
			Commit:   n.Status.Commit,
			Heard:    ms(n.Status.LastHeartbeat),
			StandsAt: ms(n.Status.ElectionAt),
			Log:      []Entry{},
		}
		if !n.Up {
			node.Heard, node.StandsAt = 0, 0
		}
		for _, e := range n.Log {
			node.Log = append(node.Log, Entry{Term: e.Term, Key: e.Key, Value: e.Value})
		}
		v.Nodes = append(v.Nodes, node)
	}
	for _, f := range s.sim.InFlight() {
		kind, term, entries := describe(f.Message)
		v.Flights = append(v.Flights, Flight{
			From: f.Message.From, To: f.Message.To, Kind: kind, Term: term, Entries: entries,
			Sent: ms(f.SentAt), Arrives: ms(f.ArrivesAt),
		})
	}
	events := s.sim.EventsSince(s.seen)
	s.seen += len(events)
	for _, e := range events {
		v.Events = append(v.Events, Event{
			At: ms(e.At), Kind: string(e.Kind), Node: e.Node, Peer: e.Peer,
			Term: e.Term, Index: e.Index, Reason: e.Reason,
		})
	}
	return v
}

func describe(m raft.Message) (kind string, term int64, entries int) {
	switch {
	case m.VoteRequest != nil:
		return "ask", m.VoteRequest.Term, 0
	case m.VoteResponse != nil && m.VoteResponse.VoteGranted:
		return "yes", m.VoteResponse.Term, 0
	case m.VoteResponse != nil:
		return "no", m.VoteResponse.Term, 0
	case m.AppendRequest != nil:
		if n := len(m.AppendRequest.Entries); n > 0 {
			return "entries", m.AppendRequest.Term, n
		}
		return "heartbeat", m.AppendRequest.Term, 0
	case m.AppendResponse.Success:
		return "ack", m.AppendResponse.Term, 0
	}
	return "reject", m.AppendResponse.Term, 0
}
