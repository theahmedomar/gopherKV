package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"gopherKV/raft"
)

type wal struct {
	file *os.File
}

func openWAL(path string) (*wal, raft.State, error) {
	var state raft.State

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
		var rec raft.Record
		err := json.Unmarshal(raw[valid:valid+end], &rec)
		if err == nil {
			err = state.Replay(rec)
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

func (w *wal) Save(records ...raft.Record) error {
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
