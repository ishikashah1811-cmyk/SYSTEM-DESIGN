package server

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/raft"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

// Replicated returns the Backend for a node in a Raft cluster. A write
// becomes a command in the Raft log; once a majority of nodes have saved it,
// every node applies it to its own copy of the store, s (see StateMachine). A
// read is answered from s once the leader has confirmed s is up to date
// (raft.Node.ReadIndex).
func Replicated(s *store.Store, node *raft.Node) Backend {
	return replicated{store: s, node: node}
}

type replicated struct {
	store *store.Store
	node  *raft.Node
}

func (r replicated) Get(ctx context.Context, key string) (string, bool, error) {
	if err := r.node.ReadIndex(ctx); err != nil {
		return "", false, err
	}
	v, ok := r.store.Get(key)
	return v, ok, nil
}

func (r replicated) GetLocal(key string) (string, bool) { return r.store.Get(key) }

func (r replicated) Propose(ctx context.Context, cmd store.Command) (store.Result, error) {
	// Never log a command the store would reject: every node would fail
	// to apply it, and a logged command can never be taken back.
	if err := cmd.Validate(); err != nil {
		return store.Result{}, err
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return store.Result{}, err
	}
	out, err := r.node.Propose(ctx, data)
	if err != nil {
		return store.Result{}, err
	}
	a, ok := out.(applied)
	if !ok {
		return store.Result{}, fmt.Errorf("unexpected apply result %T", out)
	}
	return a.result, a.err
}

// applied is what the state machine returns for each command.
type applied struct {
	result store.Result
	err    error
}

// StateMachine returns s as the state machine a raft.Node replicates: it
// decodes each committed command and applies it to s, and saves or
// replaces all of s for snapshots.
func StateMachine(s *store.Store) raft.StateMachine {
	return machine{s}
}

type machine struct{ store *store.Store }

func (m machine) Apply(command json.RawMessage) any {
	var cmd store.Command
	if err := json.Unmarshal(command, &cmd); err != nil {
		return applied{err: err}
	}
	res, err := m.store.Apply(cmd)
	return applied{result: res, err: err}
}

func (m machine) Snapshot() (json.RawMessage, error) { return m.store.Snapshot() }

func (m machine) Restore(data json.RawMessage) error { return m.store.Restore(data) }
