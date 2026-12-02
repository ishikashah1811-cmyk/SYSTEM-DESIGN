// Package server is the HTTP API for the key-value store.
package server

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

const maxBody = 1 << 20

// Backend is what the HTTP API needs from the rest of the node. Reads are
// served from local state; writes go through Propose, which returns once the
// command has been applied.
//
// Today the backend is Direct, which applies writes immediately. With Raft it
// will be the Raft node: Propose then returns only after the entry commits,
// and fails on a follower.
type Backend interface {
	Get(key string) (value string, ok bool)
	Propose(ctx context.Context, cmd store.Command) (store.Result, error)
}

// Direct returns a Backend that applies writes straight to s with no
// replication. It is the single-node mode, and a simple backend for tests.
func Direct(s *store.Store) Backend { return direct{s} }

type direct struct{ s *store.Store }

func (d direct) Get(key string) (string, bool) { return d.s.Get(key) }

func (d direct) Propose(_ context.Context, cmd store.Command) (store.Result, error) {
	return d.s.Apply(cmd)
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

// unavailable reports a write the backend could not apply. Once Raft is in,
// this is where a follower will point the client at the leader.
func unavailable(w http.ResponseWriter, err error) {
	reply(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
}

// New returns the HTTP handler for the key-value API.
func New(b Backend) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		value, ok := b.Get(key)
		if !ok {
			reply(w, http.StatusNotFound, map[string]string{"error": "key not found"})
			return
		}
		reply(w, http.StatusOK, map[string]string{"key": key, "value": value})
	})

	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Value *string `json:"value"`
		}
		err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&body)
		if err != nil || body.Value == nil {
			reply(w, http.StatusBadRequest, map[string]string{"error": "value must be a string"})
			return
		}
		cmd := store.Command{Op: store.OpPut, Key: r.PathValue("key"), Value: *body.Value}
		if _, err := b.Propose(r.Context(), cmd); err != nil {
			unavailable(w, err)
			return
		}
		reply(w, http.StatusOK, map[string]bool{"ok": true})
	})

	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		res, err := b.Propose(r.Context(), store.Command{Op: store.OpDelete, Key: r.PathValue("key")})
		if err != nil {
			unavailable(w, err)
			return
		}
		reply(w, http.StatusOK, map[string]bool{"deleted": res.Existed})
	})

	return mux
}
