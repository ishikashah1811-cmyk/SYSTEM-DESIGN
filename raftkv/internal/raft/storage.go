package raft

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/wal"
)

// State is what a node must still know after a restart (Raft paper,
// Figure 2). Forgetting its vote would let a node vote twice in one term, so
// two candidates could both win; forgetting log entries could lose writes
// that were already confirmed.
type State struct {
	Term     int
	VotedFor string
	Snapshot Snapshot   // Index 0 means none yet
	Log      []LogEntry // the entries after the snapshot: Log[i] has index Snapshot.Index+i+1
}

// Storage saves a node's State as it changes. Each method must not return
// until the change is safely on disk.
type Storage interface {
	SaveTermAndVote(term int, votedFor string) error
	// SaveEntries stores entries starting at log index from, replacing the
	// entry already at from and dropping every entry after it.
	SaveEntries(from int, entries []LogEntry) error
	// SaveAll replaces everything saved with st. A node calls it after
	// taking or receiving a snapshot, to drop the entries the snapshot
	// covers.
	SaveAll(st State) error
}

// FileStorage keeps the State in a write-ahead log file. Each change is
// appended as a line: a term and vote, a snapshot, or one log entry with
// its index. Opening the file replays the lines in order to rebuild the
// State. SaveAll rewrites the file from scratch, which keeps it from
// growing forever.
type FileStorage struct {
	log *wal.WAL
}

type termAndVote struct {
	Term     int    `json:"term"`
	VotedFor string `json:"votedFor"`
}

type snapshotRecord struct {
	Snapshot Snapshot `json:"snapshot"`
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
			Snapshot *Snapshot `json:"snapshot"`
			Index    int       `json:"index"`
			Entry    *LogEntry `json:"entry"`
		}
		if err := json.Unmarshal(rec, &r); err != nil {
			return err
		}
		switch {
		case r.Snapshot != nil: // replaces the log up to its index
			st.Snapshot, st.Log = *r.Snapshot, nil
		case r.Entry != nil:
			first, next := st.Snapshot.Index+1, st.Snapshot.Index+len(st.Log)+1
			if r.Index < first || r.Index > next {
				return fmt.Errorf("entry %d does not follow the log, which ends at %d", r.Index, next-1)
			}
			st.Log = append(st.Log[:r.Index-first], *r.Entry) // drops anything after it
		default:
			st.Term, st.VotedFor = r.Term, r.VotedFor
		}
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
	return f.log.Append(entryRecords(from, entries)...)
}

func (f *FileStorage) SaveAll(st State) error {
	recs := []any{termAndVote{Term: st.Term, VotedFor: st.VotedFor}}
	if st.Snapshot.Index > 0 {
		recs = append(recs, snapshotRecord{st.Snapshot})
	}
	return f.log.Rewrite(slices.Concat(recs, entryRecords(st.Snapshot.Index+1, st.Log))...)
}

func entryRecords(from int, entries []LogEntry) []any {
	recs := make([]any, len(entries))
	for i, e := range entries {
		recs[i] = entryRecord{Index: from + i, Entry: e}
	}
	return recs
}

func (f *FileStorage) Close() error {
	return f.log.Close()
}
