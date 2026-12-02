package store

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/wal"
)

// Durable is a Store whose writes are saved to a write-ahead log on disk
// before they are applied in memory, and which rebuilds itself from that log
// when opened. It is the single-node backend; once Raft is in place, the Raft
// node owns the log and calls Store.Apply for committed entries instead.
type Durable struct {
	mu    sync.Mutex // keeps the log's order and the apply order the same
	store *Store
	log   *wal.WAL
}

// Open restores a store from the log at path and returns it ready for writes.
func Open(path string) (*Durable, error) {
	s := New()
	w, err := wal.Open(path, func(rec json.RawMessage) error {
		var cmd Command
		if err := json.Unmarshal(rec, &cmd); err != nil {
			return err
		}
		_, err := s.Apply(cmd)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &Durable{store: s, log: w}, nil
}

func (d *Durable) Get(key string) (string, bool) {
	return d.store.Get(key)
}

// Propose saves cmd to the log, then applies it. Once it returns without an
// error, the write survives a crash.
func (d *Durable) Propose(_ context.Context, cmd Command) (Result, error) {
	// Never save a command that replay would reject: the log would no
	// longer open.
	if err := cmd.validate(); err != nil {
		return Result{}, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if cmd.Op == OpDelete {
		if _, ok := d.store.Get(cmd.Key); !ok {
			return Result{}, nil // nothing to delete, so nothing to save
		}
	}
	if err := d.log.Append(cmd); err != nil {
		return Result{}, err
	}
	return d.store.Apply(cmd)
}

// Close closes the log file.
func (d *Durable) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.log.Close()
}
