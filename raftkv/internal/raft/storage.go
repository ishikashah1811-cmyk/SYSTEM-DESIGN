package raft

import (
	"encoding/json"
	"fmt"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/wal"
)

// State is what a node must still know after a restart (Raft paper,
// Figure 2). Forgetting its vote would let a node vote twice in one term, so
// two candidates could both win; forgetting log entries could lose writes
// that were already confirmed.
type State struct {
	Term     int
	VotedFor string
	Log      []LogEntry // Log[i] has index i+1
}

// Storage saves a node's State as it changes. Each method must not return
// until the change is safely on disk.
type Storage interface {
	SaveTermAndVote(term int, votedFor string) error
	// SaveEntries stores entries starting at log index from, replacing the
	// entry already at from and dropping every entry after it.
	SaveEntries(from int, entries []LogEntry) error
}

// FileStorage keeps the State in a write-ahead log file. Each change is
// appended as a line: either a term and vote, or one log entry with its
// index. Opening the file replays the lines in order to rebuild the State.
type FileStorage struct {
	log *wal.WAL
}

type termAndVote struct {
	Term     int    `json:"term"`
	VotedFor string `json:"votedFor"`
}

type entryRecord struct {
	Index int      `json:"index"`
	Entry LogEntry `json:"entry"`
}

// OpenFileStorage opens the file at path and returns it with the State it
// holds, which is empty for a new file.
func OpenFileStorage(path string) (*FileStorage, State, error) {
	var st State
	w, err := wal.Open(path, func(rec json.RawMessage) error {
		var r struct {
			Term     int       `json:"term"`
			VotedFor string    `json:"votedFor"`
			Index    int       `json:"index"`
			Entry    *LogEntry `json:"entry"`
		}
		if err := json.Unmarshal(rec, &r); err != nil {
			return err
		}
		if r.Entry == nil { // a term and vote
			st.Term, st.VotedFor = r.Term, r.VotedFor
			return nil
		}
		if r.Index < 1 || r.Index > len(st.Log)+1 {
			return fmt.Errorf("entry %d does not follow a log of %d entries", r.Index, len(st.Log))
		}
		st.Log = append(st.Log[:r.Index-1], *r.Entry) // drops anything after it
		return nil
	})
	if err != nil {
		return nil, State{}, err
	}
	return &FileStorage{log: w}, st, nil
}

func (f *FileStorage) SaveTermAndVote(term int, votedFor string) error {
	return f.log.Append(termAndVote{Term: term, VotedFor: votedFor})
}

func (f *FileStorage) SaveEntries(from int, entries []LogEntry) error {
	recs := make([]any, len(entries))
	for i, e := range entries {
		recs[i] = entryRecord{Index: from + i, Entry: e}
	}
	return f.log.Append(recs...)
}

func (f *FileStorage) Close() error {
	return f.log.Close()
}
