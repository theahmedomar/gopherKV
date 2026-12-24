// Package raft holds the consensus rules and nothing else. Time, messages and
// proposals go in; messages, committed entries and events come out. The same
// inputs always give the same outputs.
package raft

import (
	"fmt"
	"math/rand"
	"slices"
	"time"
)

const (
	minElectionTimeout = 150 * time.Millisecond
	maxElectionTimeout = 300 * time.Millisecond
	heartbeatInterval  = 50 * time.Millisecond
	quorumTimeout      = time.Second
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	}
	return "Unknown"
}

type EventKind string

const (
	ElectionStarted EventKind = "election-started"
	VoteGranted     EventKind = "vote-granted"
	VoteRefused     EventKind = "vote-refused"
	LeaderElected   EventKind = "leader-elected"
	SteppedDown     EventKind = "stepped-down"
	EntryAppended   EventKind = "entry-appended"
	EntryCommitted  EventKind = "entry-committed"
	AppendRefused   EventKind = "append-refused"
	LogTruncated    EventKind = "log-truncated"
)

type Event struct {
	Kind   EventKind
	Node   string
	Peer   string
	Term   int64
	Index  int64
	Reason string
}

type Output struct {
	Messages  []Message
	Committed []Entry
	Events    []Event
}

type Config struct {
	ID      string
	Peers   []string
	Storage Storage
	Rand    *rand.Rand
}

type Status struct {
	ID            string
	Role          Role
	Term          int64
	LeaderID      string
	VotedFor      string
	LastHeartbeat time.Time
	ElectionAt    time.Time // when it stands for election if it hears nothing
	Commit        int64
	LastIndex     int64
}

// Raft is one node. It is not safe for concurrent use, and must be discarded
// after a storage error.
type Raft struct {
	id      string
	peers   []string
	storage Storage
	rand    *rand.Rand

	term     int64
	votedFor string
	log      []Entry
	commit   int64

	role     Role
	leaderID string
	votes    map[string]bool

	now             time.Time
	lastHeartbeat   time.Time
	electionTimeout time.Duration

	lastBroadcast time.Time
	nextIndex     map[string]int64
	matchIndex    map[string]int64
	lastContact   map[string]time.Time

	out Output
	err error
}

func New(cfg Config, state State, now time.Time) *Raft {
	r := &Raft{
		id:            cfg.ID,
		peers:         slices.Sorted(slices.Values(cfg.Peers)),
		storage:       cfg.Storage,
		rand:          cfg.Rand,
		term:          state.Term,
		votedFor:      state.VotedFor,
		log:           slices.Clone(state.Log),
		commit:        state.Commit,
		now:           now,
		lastHeartbeat: now,
		votes:         make(map[string]bool),
		nextIndex:     make(map[string]int64),
		matchIndex:    make(map[string]int64),
		lastContact:   make(map[string]time.Time),
	}
	r.resetElectionTimeout()
	return r
}

func (r *Raft) Status() Status {
	return Status{
		ID:            r.id,
		Role:          r.role,
		Term:          r.term,
		LeaderID:      r.leaderID,
		VotedFor:      r.votedFor,
		LastHeartbeat: r.lastHeartbeat,
		ElectionAt:    r.lastHeartbeat.Add(r.electionTimeout),
		Commit:        r.commit,
		LastIndex:     r.lastIndex(),
	}
}

func (r *Raft) Committed(entry Entry) bool {
	return r.commit >= entry.Index && r.termAt(entry.Index) == entry.Term
}

func (r *Raft) Log() []Entry {
	return slices.Clone(r.log)
}

// Tick reports the passage of time. Call it several times per heartbeat.
func (r *Raft) Tick(now time.Time) (Output, error) {
	r.now = now
	if r.role != Leader {
		if now.Sub(r.lastHeartbeat) > r.electionTimeout {
			r.startElection()
		}
	} else if now.Sub(r.lastBroadcast) >= heartbeatInterval {
		if r.hasQuorum() {
			r.broadcast(true)
		} else {
			r.stepDown(r.term, "lost contact with the majority")
		}
	}
	return r.flush()
}

// Step handles one message. A reply is a Message addressed to m.From.
func (r *Raft) Step(now time.Time, m Message) (Output, error) {
	if err := r.validate(m); err != nil {
		return Output{}, err
	}
	r.now = now
	switch {
	case m.VoteRequest != nil:
		r.send(Message{To: m.From, VoteResponse: r.handleVoteRequest(*m.VoteRequest)})
	case m.VoteResponse != nil:
		r.handleVoteResponse(*m.VoteResponse)
	case m.AppendRequest != nil:
		r.send(Message{To: m.From, AppendResponse: r.handleAppendRequest(*m.AppendRequest)})
	case m.AppendResponse != nil:
		r.handleAppendResponse(*m.AppendResponse)
	}
	return r.flush()
}

func (r *Raft) Propose(now time.Time, operation, key string, value any) (Entry, Output, error) {
	if r.role != Leader {
		return Entry{}, Output{}, ErrNotLeader
	}
	r.now = now
	entry := r.appendLocal(operation, key, value)
	r.broadcast(false)
	out, err := r.flush()
	return entry, out, err
}

func (r *Raft) flush() (Output, error) {
	out := r.out
	r.out = Output{}
	if r.err != nil {
		return Output{}, r.err
	}
	return out, nil
}

func (r *Raft) save(records ...Record) {
	if r.err == nil && len(records) > 0 {
		r.err = r.storage.Save(records...)
	}
}

func (r *Raft) saveVote() {
	r.save(Record{Type: RecordVote, Term: r.term, Vote: r.votedFor})
}

func (r *Raft) send(m Message) {
	m.From = r.id
	r.out.Messages = append(r.out.Messages, m)
}

func (r *Raft) emit(e Event) {
	e.Node = r.id
	e.Term = r.term
	r.out.Events = append(r.out.Events, e)
}

func (r *Raft) quorum() int {
	return (len(r.peers)+1)/2 + 1
}

func (r *Raft) lastIndex() int64 {
	return int64(len(r.log))
}

func (r *Raft) termAt(index int64) int64 {
	if index == 0 {
		return 0
	}
	return r.log[index-1].Term
}

func (r *Raft) resetElectionTimeout() {
	spread := int64(maxElectionTimeout - minElectionTimeout)
	r.electionTimeout = minElectionTimeout + time.Duration(r.rand.Int63n(spread))
}

func (r *Raft) startElection() {
	r.term++
	r.role = Candidate
	r.leaderID = ""
	r.votedFor = r.id
	r.votes = map[string]bool{r.id: true}
	r.lastHeartbeat = r.now
	r.resetElectionTimeout()
	r.saveVote()
	r.emit(Event{Kind: ElectionStarted})

	for _, peer := range r.peers {
		r.send(Message{To: peer, VoteRequest: &VoteRequest{
			Term:         r.term,
			CandidateID:  r.id,
			LastLogIndex: r.lastIndex(),
			LastLogTerm:  r.termAt(r.lastIndex()),
		}})
	}
}

func (r *Raft) stepDown(term int64, reason string) {
	if term > r.term {
		r.term = term
		r.votedFor = ""
		r.saveVote()
	}
	if r.role != Follower {
		r.emit(Event{Kind: SteppedDown, Reason: reason})
	}
	// Otherwise the timer keeps running: a candidate that can't win must not be
	// able to hold back one that can.
	if r.role == Leader {
		r.lastHeartbeat = r.now
	}
	r.role = Follower
	r.leaderID = ""
	r.votes = make(map[string]bool)
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.leaderID = r.id
	for _, peer := range r.peers {
		r.nextIndex[peer] = r.lastIndex() + 1
		r.matchIndex[peer] = 0
		r.lastContact[peer] = r.now
	}
	r.emit(Event{Kind: LeaderElected, Reason: fmt.Sprintf("%d of %d votes", len(r.votes), len(r.peers)+1)})

	// Committing an entry from this term also commits everything before it.
	r.appendLocal(OpNoop, "", nil)
	r.broadcast(false)
}

func (r *Raft) handleVoteRequest(req VoteRequest) *VoteResponse {
	refuse := func(reason string) *VoteResponse {
		r.emit(Event{Kind: VoteRefused, Peer: req.CandidateID, Reason: reason})
		return &VoteResponse{Term: r.term, VoterID: r.id}
	}

	if req.Term < r.term {
		return refuse("its term is old")
	}
	if req.Term > r.term {
		r.stepDown(req.Term, "saw a newer term")
	}
	if r.votedFor != "" && r.votedFor != req.CandidateID {
		return refuse("already voted for " + r.votedFor)
	}
	last := r.termAt(r.lastIndex())
	if req.LastLogTerm < last || (req.LastLogTerm == last && req.LastLogIndex < r.lastIndex()) {
		return refuse("its log is behind")
	}

	if r.votedFor == "" {
		r.votedFor = req.CandidateID
		r.saveVote()
	}
	r.lastHeartbeat = r.now
	r.emit(Event{Kind: VoteGranted, Peer: req.CandidateID})
	return &VoteResponse{Term: r.term, VoteGranted: true, VoterID: r.id}
}

func (r *Raft) handleVoteResponse(resp VoteResponse) {
	if resp.Term > r.term {
		r.stepDown(resp.Term, "saw a newer term")
		return
	}
	if r.role != Candidate || resp.Term != r.term || !resp.VoteGranted {
		return
	}
	r.votes[resp.VoterID] = true
	if len(r.votes) >= r.quorum() {
		r.becomeLeader()
	}
}

func (r *Raft) appendLocal(operation, key string, value any) Entry {
	entry := Entry{
		Index:     r.lastIndex() + 1,
		Term:      r.term,
		Operation: operation,
		Key:       key,
		Value:     value,
		Timestamp: r.now,
	}
	r.save(Record{Type: RecordEntry, Entry: &entry})
	r.log = append(r.log, entry)
	r.emit(Event{Kind: EntryAppended, Index: entry.Index})
	return entry
}

func (r *Raft) hasQuorum() bool {
	reached := 1
	for _, peer := range r.peers {
		if r.now.Sub(r.lastContact[peer]) < quorumTimeout {
			reached++
		}
	}
	return reached >= r.quorum()
}

func (r *Raft) broadcast(heartbeat bool) {
	if heartbeat {
		r.lastBroadcast = r.now
	}
	for _, peer := range r.peers {
		prev := r.nextIndex[peer] - 1
		r.send(Message{To: peer, Heartbeat: heartbeat, AppendRequest: &AppendRequest{
			Term:         r.term,
			LeaderID:     r.id,
			PrevLogIndex: prev,
			PrevLogTerm:  r.termAt(prev),
			Entries:      slices.Clone(r.log[prev:]),
			LeaderCommit: r.commit,
		}})
	}
}

func (r *Raft) handleAppendRequest(req AppendRequest) *AppendResponse {
	reply := func(success bool, match int64) *AppendResponse {
		return &AppendResponse{
			Term:         r.term,
			Success:      success,
			NodeID:       r.id,
			LastLogIndex: r.lastIndex(),
			PrevLogIndex: req.PrevLogIndex,
			MatchIndex:   match,
		}
	}
	refuse := func(reason string) *AppendResponse {
		r.emit(Event{Kind: AppendRefused, Peer: req.LeaderID, Index: req.PrevLogIndex, Reason: reason})
		return reply(false, 0)
	}

	if req.Term < r.term {
		return refuse("its term is old")
	}
	if req.Term > r.term || r.role != Follower {
		r.stepDown(req.Term, "another node is leading")
	}
	r.leaderID = req.LeaderID
	r.lastHeartbeat = r.now

	if req.PrevLogIndex > r.lastIndex() {
		return refuse("missing earlier entries")
	}
	if r.termAt(req.PrevLogIndex) != req.PrevLogTerm {
		return refuse("earlier entry differs")
	}
	for _, entry := range req.Entries {
		if entry.Index <= r.commit && r.termAt(entry.Index) != entry.Term {
			return refuse("would overwrite a committed entry")
		}
	}
	r.merge(req.Entries)

	// Only entries this request vouches for may commit.
	verified := req.PrevLogIndex + int64(len(req.Entries))
	r.commitTo(min(req.LeaderCommit, verified))
	return reply(true, verified)
}

func (r *Raft) merge(entries []Entry) {
	var records []Record
	for i, entry := range entries {
		if entry.Index <= r.lastIndex() {
			if r.termAt(entry.Index) == entry.Term {
				continue
			}
			records = append(records, Record{Type: RecordTruncate, Index: entry.Index})
			r.log = r.log[:entry.Index-1]
			r.emit(Event{Kind: LogTruncated, Index: entry.Index})
		}
		records = append(records, Record{Type: RecordEntry, Entry: &entries[i]})
		r.log = append(r.log, entry)
		r.emit(Event{Kind: EntryAppended, Index: entry.Index})
	}
	r.save(records...)
}

func (r *Raft) handleAppendResponse(resp AppendResponse) {
	if resp.Term > r.term {
		r.stepDown(resp.Term, "saw a newer term")
		return
	}
	if r.role != Leader || resp.Term != r.term {
		return
	}
	peer := resp.NodeID
	r.lastContact[peer] = r.now

	if resp.Success {
		r.matchIndex[peer] = max(r.matchIndex[peer], resp.MatchIndex)
		r.nextIndex[peer] = max(r.nextIndex[peer], r.matchIndex[peer]+1)
		r.advanceCommit()
	} else if r.nextIndex[peer] == resp.PrevLogIndex+1 {
		r.nextIndex[peer] = max(r.matchIndex[peer]+1, min(resp.PrevLogIndex, resp.LastLogIndex+1))
	}
}

func (r *Raft) advanceCommit() {
	matched := []int64{r.lastIndex()}
	for _, peer := range r.peers {
		matched = append(matched, r.matchIndex[peer])
	}
	slices.Sort(matched)
	index := matched[len(matched)-r.quorum()]

	// Entries from earlier terms only commit through one from the current term.
	if r.termAt(index) == r.term {
		r.commitTo(index)
	}
}

func (r *Raft) commitTo(index int64) {
	for r.commit < index {
		r.commit++
		r.out.Committed = append(r.out.Committed, r.log[r.commit-1])
		r.emit(Event{Kind: EntryCommitted, Index: r.commit})
	}
}
