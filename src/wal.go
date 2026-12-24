package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
)

type walRecord struct {
	Type  string    `json:"type"`
	Term  int64     `json:"term,omitempty"`
	Vote  string    `json:"vote,omitempty"`
	Index int64     `json:"index,omitempty"`
	Entry *LogEntry `json:"entry,omitempty"`
}

const (
	recordVote     = "vote"
	recordEntry    = "entry"
	recordTruncate = "truncate" // drops entries from Index onwards
)

type hardState struct {
	term     int64
	votedFor string
	log      []LogEntry
}

type wal struct {
	file *os.File
}

func openWAL(path string) (*wal, hardState, error) {
	var state hardState

	raw, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, state, err
	}

	valid := 0
	for valid < len(raw) {
		end := bytes.IndexByte(raw[valid:], '\n')
		if end < 0 {
			break // torn final write: it was never acknowledged
		}
		var rec walRecord
		err := json.Unmarshal(raw[valid:valid+end], &rec)
		if err == nil {
			err = state.replay(rec)
		}
		if err != nil {
			return nil, state, fmt.Errorf("%s corrupt at byte %d: %w", path, valid, err)
		}
		valid += end + 1
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, state, err
	}
	if err := file.Truncate(int64(valid)); err != nil {
		return nil, state, err
	}
	if err := file.Sync(); err != nil {
		return nil, state, err
	}
	return &wal{file: file}, state, syncDir(filepath.Dir(path))
}

func (s *hardState) replay(rec walRecord) error {
	switch rec.Type {
	case recordVote:
		s.term, s.votedFor = rec.Term, rec.Vote
	case recordEntry:
		if rec.Entry == nil || rec.Entry.Index != int64(len(s.log))+1 {
			return fmt.Errorf("log entry out of sequence")
		}
		s.log = append(s.log, *rec.Entry)
	case recordTruncate:
		if rec.Index < 1 || rec.Index > int64(len(s.log)) {
			return fmt.Errorf("truncate index %d out of range", rec.Index)
		}
		s.log = s.log[:rec.Index-1]
	default:
		return fmt.Errorf("unknown record type %q", rec.Type)
	}
	return nil
}

func (w *wal) append(records ...walRecord) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, rec := range records {
		if err := enc.Encode(rec); err != nil {
			return err
		}
	}
	if _, err := w.file.Write(buf.Bytes()); err != nil {
		return err
	}
	return w.file.Sync()
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// persist must succeed before the node acts on the new state, so a failed
// write stops the process. Callers hold n.mu.
func (n *Node) persist(records ...walRecord) {
	if len(records) == 0 {
		return
	}
	if err := n.wal.append(records...); err != nil {
		log.Fatalf("Node %s: cannot persist Raft state: %v", n.ID, err)
	}
}

func (n *Node) voteRecord() walRecord {
	return walRecord{Type: recordVote, Term: n.election.currentTerm, Vote: n.election.votedFor}
}
