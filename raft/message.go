package raft

import (
	"errors"
	"fmt"
	"slices"
)

var (
	ErrNotLeader = errors.New("not leader")
	ErrInvalid   = errors.New("invalid raft message")
)

type VoteRequest struct {
	Term         int64  `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex int64  `json:"last_log_index"`
	LastLogTerm  int64  `json:"last_log_term"`
}

type VoteResponse struct {
	Term        int64  `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
	VoterID     string `json:"voter_id"`
}

type AppendRequest struct {
	Term         int64   `json:"term"`
	LeaderID     string  `json:"leader_id"`
	PrevLogIndex int64   `json:"prev_log_index"`
	PrevLogTerm  int64   `json:"prev_log_term"`
	Entries      []Entry `json:"entries"`
	LeaderCommit int64   `json:"leader_commit"`
}

type AppendResponse struct {
	Term         int64  `json:"term"`
	Success      bool   `json:"success"`
	NodeID       string `json:"node_id"`
	LastLogIndex int64  `json:"last_log_index"`
	PrevLogIndex int64  `json:"prev_log_index"`
	MatchIndex   int64  `json:"match_index"`
}

// Message carries exactly one payload.
type Message struct {
	From, To       string
	VoteRequest    *VoteRequest
	VoteResponse   *VoteResponse
	AppendRequest  *AppendRequest
	AppendResponse *AppendResponse

	// Heartbeat marks a periodic append, which a transport may skip while an
	// earlier one to the same peer is still in flight.
	Heartbeat bool
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

func (r *Raft) validate(m Message) error {
	if m.To != r.id {
		return invalid("addressed to %q", m.To)
	}
	if !slices.Contains(r.peers, m.From) {
		return invalid("unknown sender %q", m.From)
	}

	var sender string
	var term int64
	payloads := 0
	if p := m.VoteRequest; p != nil {
		payloads++
		sender, term = p.CandidateID, p.Term
	}
	if p := m.VoteResponse; p != nil {
		payloads++
		sender, term = p.VoterID, p.Term
	}
	if p := m.AppendRequest; p != nil {
		payloads++
		sender, term = p.LeaderID, p.Term
		if p.PrevLogIndex < 0 {
			return invalid("negative prev_log_index")
		}
		for i, entry := range p.Entries {
			if entry.Index != p.PrevLogIndex+int64(i)+1 {
				return invalid("entry %d out of sequence", entry.Index)
			}
		}
	}
	if p := m.AppendResponse; p != nil {
		payloads++
		sender, term = p.NodeID, p.Term
		if p.LastLogIndex < 0 || p.MatchIndex < 0 {
			return invalid("negative index")
		}
		if p.Term == r.term && r.role == Leader && p.MatchIndex > r.lastIndex() {
			return invalid("match_index %d is past the log", p.MatchIndex)
		}
	}
	if payloads != 1 {
		return invalid("%d payloads", payloads)
	}
	if sender != m.From {
		return invalid("%q claims to be %q", m.From, sender)
	}
	if term < 0 {
		return invalid("negative term")
	}
	return nil
}
