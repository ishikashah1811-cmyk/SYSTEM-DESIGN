// Package store is the key-value state machine. Every node keeps one and
// applies the same Commands in the same order, so all copies stay identical.
package store

import (
	"encoding/json"
	"fmt"
	"sync"
)

// Store is a thread-safe in-memory key-value map. Reads use Get; every write
// goes through Apply, so that writes can be replicated before they happen.
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

func New() *Store {
	return &Store{data: make(map[string]string)}
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Snapshot returns the whole store as JSON, a single object of keys and
// values. Together with the log index it was taken at, it can stand in for
// every command applied up to that point.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(s.data)
}

// Restore replaces the whole store with a snapshot. If data is not a valid
// snapshot, the store is left as it was.
func (s *Store) Restore(data []byte) error {
	var restored map[string]string
	if err := json.Unmarshal(data, &restored); err != nil {
		return fmt.Errorf("store: bad snapshot: %w", err)
	}
	if restored == nil { // the JSON was null
		restored = make(map[string]string)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = restored
	return nil
}
