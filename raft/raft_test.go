package raft

import (
	"errors"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

var t0 = time.Unix(1000, 0)

type memory struct {
	records []Record
	fail    error
}

func (m *memory) Save(records ...Record) error {
	if m.fail != nil {
		return m.fail
	}
	m.records = append(m.records, records...)
	return nil
}

func (m *memory) state(t *testing.T) State {
	t.Helper()
	var s State
	for _, rec := range m.records {
		if err := s.Replay(rec); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func newRaft(id string, disk *memory, state State) *Raft {
	var peers []string
	for _, p := range []string{"a", "b", "c"} {
		if p != id {
			peers = append(peers, p)
		}
	}
	return New(Config{ID: id, Peers: peers, Storage: disk, Rand: rand.New(rand.NewSource(int64(id[0])))}, state, t0)
}

func put(index, term int64, value string) Entry {
	return Entry{Index: index, Term: term, Operation: "PUT", Key: "x", Value: value}
}

func step(t *testing.T, r *Raft, m Message) Output {
	t.Helper()
	out, err := r.Step(t0, m)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func vote(from, to string, req VoteRequest) Message {
	req.CandidateID = from
	return Message{From: from, To: to, VoteRequest: &req}
}

func appendTo(from, to string, req AppendRequest) Message {
	req.LeaderID = from
	return Message{From: from, To: to, AppendRequest: &req}
}

func appendReply(from, to string, resp AppendResponse) Message {
	resp.NodeID = from
	return Message{From: from, To: to, AppendResponse: &resp}
}

func leaderOf(t *testing.T, disk *memory, state State) *Raft {
	t.Helper()
	a := newRaft("a", disk, state)
	if _, err := a.Tick(t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	step(t, a, Message{From: "b", To: "a", VoteResponse: &VoteResponse{Term: a.Status().Term, VoteGranted: true, VoterID: "b"}})
	if a.Status().Role != Leader {
		t.Fatalf("a is %v", a.Status().Role)
	}
	return a
}

func TestElectsLeaderAndCommits(t *testing.T) {
	nodes := map[string]*Raft{}
	committed := map[string][]Entry{}
	for _, id := range []string{"a", "b", "c"} {
		nodes[id] = newRaft(id, &memory{}, State{})
	}
	var deliver func(id string, out Output, err error)
	deliver = func(id string, out Output, err error) {
		if err != nil {
			t.Fatal(err)
		}
		committed[id] = append(committed[id], out.Committed...)
		for _, m := range out.Messages {
			reply, err := nodes[m.To].Step(t0, m)
			deliver(m.To, reply, err)
		}
	}

	out, err := nodes["a"].Tick(t0.Add(time.Second))
	deliver("a", out, err)
	_, out, err = nodes["a"].Propose(t0, "PUT", "x", "1")
	deliver("a", out, err)

	for id, n := range nodes {
		if (n.Status().Role == Leader) != (id == "a") {
			t.Errorf("%s is %v", id, n.Status().Role)
		}
	}
	if got := committed["a"]; len(got) != 2 || got[1].Value != "1" {
		t.Fatalf("leader committed %v", got)
	}

	b := nodes["b"]
	out = step(t, b, appendTo("a", "b", AppendRequest{Term: 1, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 2}))
	committed["b"] = append(committed["b"], out.Committed...)
	if !reflect.DeepEqual(committed["b"], committed["a"]) {
		t.Fatalf("b committed %v, a committed %v", committed["b"], committed["a"])
	}
}

func TestOneVotePerTerm(t *testing.T) {
	disk := &memory{}
	c := newRaft("c", disk, State{})
	if out := step(t, c, vote("a", "c", VoteRequest{Term: 2})); !out.Messages[0].VoteResponse.VoteGranted {
		t.Fatal("first vote refused")
	}
	if out := step(t, c, vote("b", "c", VoteRequest{Term: 2})); out.Messages[0].VoteResponse.VoteGranted {
		t.Fatal("voted twice in term 2")
	}
	c = newRaft("c", disk, disk.state(t))
	if out := step(t, c, vote("b", "c", VoteRequest{Term: 2})); out.Messages[0].VoteResponse.VoteGranted {
		t.Fatal("voted twice in term 2 after a restart")
	}
	if out := step(t, c, vote("a", "c", VoteRequest{Term: 2})); !out.Messages[0].VoteResponse.VoteGranted {
		t.Fatal("repeated request from the chosen candidate refused")
	}
}

func TestRefusesCandidateWithOlderLog(t *testing.T) {
	c := newRaft("c", &memory{}, State{Term: 2, Log: []Entry{put(1, 1, "1"), put(2, 2, "2")}})
	for _, req := range []VoteRequest{{Term: 3, LastLogIndex: 1, LastLogTerm: 2}, {Term: 4, LastLogIndex: 9, LastLogTerm: 1}} {
		if out := step(t, c, vote("a", "c", req)); out.Messages[0].VoteResponse.VoteGranted {
			t.Fatalf("granted %+v", req)
		}
	}
}

func TestStepDownInSameTermKeepsVote(t *testing.T) {
	a := leaderOf(t, &memory{}, State{})
	// No peer answers for longer than the quorum timeout.
	if _, err := a.Tick(t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if s := a.Status(); s.Role != Follower || s.Term != 1 {
		t.Fatalf("leader did not step down in its term: %+v", s)
	}
	out := step(t, a, vote("b", "a", VoteRequest{Term: 1, LastLogIndex: 9, LastLogTerm: 1}))
	if out.Messages[0].VoteResponse.VoteGranted {
		t.Fatal("voted twice in term 1")
	}
}

func TestCommitIsBoundedByVerifiedEntries(t *testing.T) {
	a := newRaft("a", &memory{}, State{Term: 1, Log: []Entry{put(1, 1, "good"), put(2, 1, "divergent")}})
	out := step(t, a, appendTo("b", "a", AppendRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 2}))
	if len(out.Committed) != 1 || out.Committed[0].Value != "good" {
		t.Fatalf("committed %v", out.Committed)
	}
	if got := out.Messages[0].AppendResponse.MatchIndex; got != 1 {
		t.Fatalf("claimed to match up to %d, but only 1 was verified", got)
	}
}

func TestInvalidMessagesChangeNothing(t *testing.T) {
	good := []Entry{put(1, 1, "good")}
	for name, m := range map[string]Message{
		"unknown sender":      appendTo("x", "a", AppendRequest{Term: 9}),
		"wrong recipient":     appendTo("b", "c", AppendRequest{Term: 9}),
		"negative prev index": appendTo("b", "a", AppendRequest{Term: 9, PrevLogIndex: -1}),
		"zero entry index":    appendTo("b", "a", AppendRequest{Term: 9, Entries: []Entry{put(0, 9, "bad")}}),
		"gap in entries":      appendTo("b", "a", AppendRequest{Term: 9, Entries: []Entry{put(1, 1, "good"), put(3, 9, "bad")}}),
		"unknown candidate":   vote("x", "a", VoteRequest{Term: 9}),
		"negative term":       vote("b", "a", VoteRequest{Term: -1}),
		"claims other sender": {From: "b", To: "a", VoteRequest: &VoteRequest{Term: 9, CandidateID: "c"}},
		"no payload":          {From: "b", To: "a"},
	} {
		t.Run(name, func(t *testing.T) {
			disk := &memory{}
			a := newRaft("a", disk, State{Term: 1, Log: good, Commit: 1})
			out, err := a.Step(t0, m)
			if !errors.Is(err, ErrInvalid) || !reflect.DeepEqual(out, Output{}) {
				t.Fatalf("out=%+v err=%v", out, err)
			}
			if a.Status().Term != 1 || !reflect.DeepEqual(a.Log(), good) || len(disk.records) != 0 {
				t.Fatalf("state changed: %+v", a.Status())
			}
		})
	}

	t.Run("overwrites committed", func(t *testing.T) {
		a := newRaft("a", &memory{}, State{Term: 1, Log: good, Commit: 1})
		out := step(t, a, appendTo("b", "a", AppendRequest{Term: 1, Entries: []Entry{put(1, 9, "bad")}}))
		if out.Messages[0].AppendResponse.Success || !reflect.DeepEqual(a.Log(), good) {
			t.Fatal("committed entry overwritten")
		}
	})
	t.Run("match past the log", func(t *testing.T) {
		a := leaderOf(t, &memory{}, State{})
		_, err := a.Step(t0, appendReply("b", "a", AppendResponse{Term: 1, Success: true, MatchIndex: 99}))
		if !errors.Is(err, ErrInvalid) || a.Status().Commit != 0 {
			t.Fatalf("err=%v commit=%d", err, a.Status().Commit)
		}
	})
}

func TestStorageFailureReleasesNothing(t *testing.T) {
	broken := errors.New("disk full")
	for name, act := range map[string]func(*Raft, *memory) (Output, error){
		"vote": func(a *Raft, _ *memory) (Output, error) {
			return a.Step(t0, vote("b", "a", VoteRequest{Term: 5, LastLogIndex: 9, LastLogTerm: 9}))
		},
		"append": func(a *Raft, _ *memory) (Output, error) {
			return a.Step(t0, appendTo("b", "a", AppendRequest{Term: 1, PrevLogIndex: 1, PrevLogTerm: 1, Entries: []Entry{put(2, 1, "y")}, LeaderCommit: 2}))
		},
		"election": func(a *Raft, _ *memory) (Output, error) { return a.Tick(t0.Add(time.Second)) },
	} {
		t.Run(name, func(t *testing.T) {
			disk := &memory{fail: broken}
			a := newRaft("a", disk, State{Term: 1, Log: []Entry{put(1, 1, "x")}})
			if out, err := act(a, disk); !errors.Is(err, broken) || !reflect.DeepEqual(out, Output{}) {
				t.Fatalf("out=%+v err=%v", out, err)
			}
		})
	}
	t.Run("proposal", func(t *testing.T) {
		disk := &memory{}
		a := leaderOf(t, disk, State{})
		disk.fail = broken
		if _, out, err := a.Propose(t0, "PUT", "x", "1"); !errors.Is(err, broken) || !reflect.DeepEqual(out, Output{}) {
			t.Fatalf("out=%+v err=%v", out, err)
		}
	})
}

func TestStaleAndDuplicateReplies(t *testing.T) {
	a := leaderOf(t, &memory{}, State{Term: 1, Log: []Entry{put(1, 1, "1"), put(2, 1, "2"), put(3, 1, "3")}})
	now := t0
	next := func() int64 {
		now = now.Add(heartbeatInterval)
		out, err := a.Tick(now)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range out.Messages {
			if m.To == "c" {
				return m.AppendRequest.PrevLogIndex + 1
			}
		}
		t.Fatal("no message to c")
		return 0
	}

	step(t, a, appendReply("c", "a", AppendResponse{Term: 1, Success: true, MatchIndex: 4}))
	if a.Status().Commit != 0 {
		t.Fatal("old-term reply committed an entry")
	}
	refusal := appendReply("c", "a", AppendResponse{Term: 2, PrevLogIndex: 3, LastLogIndex: 9})
	step(t, a, refusal)
	step(t, a, refusal)
	if got := next(); got != 3 {
		t.Fatalf("next=%d after a repeated refusal, want 3", got)
	}

	success := appendReply("c", "a", AppendResponse{Term: 2, Success: true, MatchIndex: 4})
	step(t, a, success)
	step(t, a, appendReply("c", "a", AppendResponse{Term: 2, Success: true, MatchIndex: 2}))
	if out := step(t, a, success); len(out.Committed) != 0 {
		t.Fatal("repeated success committed again")
	}
	if commit, got := a.Status().Commit, next(); commit != 4 || got != 5 {
		t.Fatalf("commit=%d next=%d, want 4 and 5", commit, got)
	}
}

func TestTimeJumpStartsOneElection(t *testing.T) {
	a := newRaft("a", &memory{}, State{Term: 3})
	for range 5 {
		if _, err := a.Tick(t0.Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if got := a.Status().Term; got != 4 {
		t.Fatalf("term=%d, want 4", got)
	}
}

func TestEarlierTermCommitsOnlyThroughCurrentTerm(t *testing.T) {
	a := leaderOf(t, &memory{}, State{Term: 1, Log: []Entry{put(1, 1, "old")}})
	step(t, a, appendReply("b", "a", AppendResponse{Term: 2, Success: true, MatchIndex: 1}))
	if a.Status().Commit != 0 {
		t.Fatal("term-1 entry committed by counting copies")
	}
	out := step(t, a, appendReply("b", "a", AppendResponse{Term: 2, Success: true, MatchIndex: 2}))
	if len(out.Committed) != 2 || out.Committed[1].Operation != OpNoop {
		t.Fatalf("committed %v", out.Committed)
	}
}

func TestFollowerRepairsDivergentLog(t *testing.T) {
	disk := &memory{}
	a := newRaft("a", disk, State{})
	step(t, a, appendTo("b", "a", AppendRequest{Term: 1, Entries: []Entry{put(1, 1, "1"), put(2, 1, "wrong"), put(3, 1, "wrong")}}))
	want := []Entry{put(1, 1, "1"), put(2, 2, "right")}
	out := step(t, a, appendTo("c", "a", AppendRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: want[1:]}))
	if !out.Messages[0].AppendResponse.Success || !reflect.DeepEqual(a.Log(), want) || !reflect.DeepEqual(disk.state(t).Log, want) {
		t.Fatalf("log=%v disk=%v", a.Log(), disk.state(t).Log)
	}
	// A delayed copy of older entries must not cut the log back.
	step(t, a, appendTo("c", "a", AppendRequest{Term: 2, Entries: want[:1]}))
	if !reflect.DeepEqual(a.Log(), want) {
		t.Fatalf("log=%v", a.Log())
	}
}

func TestRefusedCandidateDoesNotDelayElection(t *testing.T) {
	a := newRaft("a", &memory{}, State{Term: 2, Log: []Entry{put(1, 2, "newest")}})
	at := t0
	for term := int64(3); term < 10; term++ {
		at = at.Add(100 * time.Millisecond)
		if _, err := a.Step(at, vote("b", "a", VoteRequest{Term: term})); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Tick(at); err != nil {
			t.Fatal(err)
		}
		if a.Status().Role == Candidate {
			return
		}
	}
	t.Fatal("a candidate that cannot win kept this node from standing")
}

func TestVoteFromEarlierTermIsNotCounted(t *testing.T) {
	a := newRaft("a", &memory{}, State{})
	for i := range 2 {
		if _, err := a.Tick(t0.Add(time.Duration(i+1) * time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	step(t, a, Message{From: "b", To: "a", VoteResponse: &VoteResponse{Term: 1, VoteGranted: true, VoterID: "b"}})
	if s := a.Status(); s.Term != 2 || s.Role != Candidate {
		t.Fatalf("late vote from term 1 changed term %d to %v", s.Term, s.Role)
	}
}
