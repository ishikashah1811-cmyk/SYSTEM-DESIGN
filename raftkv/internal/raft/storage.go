package raft

import (
	"encoding/json"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/wal"
)

// State is what a node must still know after a restart (Raft paper,
// Figure 2). Forgetting its vote would let a node vote twice in one term,
// and then two candidates could both win. The log joins it when replication
// is added.
type State struct {
	Term     int    `json:"term"`
	VotedFor string `json:"votedFor"`
}

// Storage saves a node's State. Save must not return until the State is safe.
type Storage interface {
	Save(State) error
}

// FileStorage keeps the State in a write-ahead log file: every Save appends
// the new State, and the last one wins when the file is opened again.
type FileStorage struct {
	log *wal.WAL
}

// OpenFileStorage opens the file at path and returns it with the State that
// was saved last, or the zero State for a new file.
func OpenFileStorage(path string) (*FileStorage, State, error) {
	var saved State
	w, err := wal.Open(path, func(rec json.RawMessage) error {
		saved = State{}
		return json.Unmarshal(rec, &saved)
	})
	if err != nil {
		return nil, State{}, err
	}
	return &FileStorage{log: w}, saved, nil
}

func (f *FileStorage) Save(s State) error {
	return f.log.Append(s)
}

func (f *FileStorage) Close() error {
	return f.log.Close()
}
