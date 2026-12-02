// Package store is the key-value state machine. Every node keeps one and
// applies the same Commands in the same order, so all copies stay identical.
package store

import "sync"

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
