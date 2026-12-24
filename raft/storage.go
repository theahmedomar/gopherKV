package raft

import (
	"fmt"
	"time"
)

// OpNoop marks the entry a leader writes when its term starts.
const OpNoop = "NOOP"

type Entry struct {
	Index     int64     `json:"index"`
	Term      int64     `json:"term"`
	Operation string    `json:"operation"`
	Key       string    `json:"key"`
	Value     any       `json:"value"`
	Timestamp time.Time `json:"timestamp"`
}

const (
	RecordVote     = "vote"
	RecordEntry    = "entry"
	RecordTruncate = "truncate" // drops entries from Index onwards
)

type Record struct {
	Type  string `json:"type"`
	Term  int64  `json:"term,omitempty"`
	Vote  string `json:"vote,omitempty"`
	Index int64  `json:"index,omitempty"`
	Entry *Entry `json:"entry,omitempty"`
}

// Storage must not return until the records would survive a crash.
type Storage interface {
	Save(records ...Record) error
}

// State is what a node starts from: replayed records, plus how much of the
// log the caller has already applied.
type State struct {
	Term     int64
	VotedFor string
	Log      []Entry
	Commit   int64
}

func (s *State) Replay(rec Record) error {
	switch rec.Type {
	case RecordVote:
		s.Term, s.VotedFor = rec.Term, rec.Vote
	case RecordEntry:
		if rec.Entry == nil || rec.Entry.Index != int64(len(s.Log))+1 {
			return fmt.Errorf("log entry out of sequence")
		}
		s.Log = append(s.Log, *rec.Entry)
	case RecordTruncate:
		if rec.Index < 1 || rec.Index > int64(len(s.Log)) {
			return fmt.Errorf("truncate index %d out of range", rec.Index)
		}
		s.Log = s.Log[:rec.Index-1]
	default:
		return fmt.Errorf("unknown record type %q", rec.Type)
	}
	return nil
}
