// Package store is the key-value state machine. Every node keeps one and
// applies the same Commands in the same order, so all copies stay identical.
package store

import (
	"encoding/json"
	"fmt"
	"sync"
)

// MaxSessions is how many clients a Store remembers the latest write of.
// Past that, it forgets the client it heard from least recently, so a retry
// from that client would be applied again.
const MaxSessions = 10000

// Store is a thread-safe in-memory key-value map. Reads use Get; every write
// goes through Apply, so that writes can be replicated before they happen.
type Store struct {
	mu       sync.RWMutex
	data     map[string]string
	sessions map[string]*session // client ID -> its latest write
	// clock counts the writes that carry a client ID. It orders sessions by
	// when they were last used, the same way on every node, since it only
	// depends on the commands applied.
	clock       uint64
	maxSessions int
}

// session is what the store remembers about one client: its latest write
// and the answer that write got.
type session struct {
	Seq     uint64 `json:"seq"`
	Existed bool   `json:"existed,omitempty"`
	Used    uint64 `json:"used"` // the clock when the client last wrote
}

func New() *Store {
	return &Store{
		data:        make(map[string]string),
		sessions:    make(map[string]*session),
		maxSessions: MaxSessions,
	}
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// remember records that client's write seq was applied, and forgets the
// least recently used client if there are now too many. Caller holds s.mu.
func (s *Store) remember(client string, seq uint64, existed bool) {
	s.clock++
	s.sessions[client] = &session{Seq: seq, Existed: existed, Used: s.clock}
	if len(s.sessions) <= s.maxSessions {
		return
	}
	oldest := ""
	for id, sess := range s.sessions {
		if oldest == "" || sess.Used < s.sessions[oldest].Used {
			oldest = id
		}
	}
	delete(s.sessions, oldest)
}

// snapshot is the JSON form of a whole Store.
type snapshot struct {
	Version  int                 `json:"version"`
	Data     map[string]string   `json:"data"`
	Sessions map[string]*session `json:"sessions,omitempty"`
	Clock    uint64              `json:"clock,omitempty"`
}

// snapshotVersion marks the snapshot format. Snapshots taken before client
// sessions existed have no version: they are a single object of keys and
// values, and Restore still reads them.
const snapshotVersion = 2

// Snapshot returns the whole store as JSON: the data and the client
// sessions. Together with the log index it was taken at, it can stand in
// for every command applied up to that point.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(snapshot{Version: snapshotVersion, Data: s.data, Sessions: s.sessions, Clock: s.clock})
}

// Restore replaces the whole store with a snapshot. If data is not a valid
// snapshot, the store is left as it was.
func (s *Store) Restore(data []byte) error {
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil || snap.Version != snapshotVersion {
		// An older snapshot: just keys and values. (In one of those, any
		// field of snapshot above would hold a string, and fail to decode.)
		var old map[string]string
		if err := json.Unmarshal(data, &old); err != nil {
			return fmt.Errorf("store: bad snapshot: %w", err)
		}
		snap = snapshot{Data: old}
	}
	if snap.Data == nil { // the JSON was null
		snap.Data = make(map[string]string)
	}
	if snap.Sessions == nil {
		snap.Sessions = make(map[string]*session)
	}
	for id, sess := range snap.Sessions {
		if sess == nil || id == "" {
			delete(snap.Sessions, id)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data, s.sessions, s.clock = snap.Data, snap.Sessions, snap.Clock
	return nil
}
