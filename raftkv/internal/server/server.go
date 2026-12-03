// Package server is the HTTP API for the key-value store.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/raft"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

const (
	maxBody = 1 << 20
	// writeTimeout is how long a write waits to be committed before the
	// client is told it could not be confirmed.
	writeTimeout = 5 * time.Second

	// forwardedHeader marks a write that a follower passed on to the
	// leader. A node never passes such a write on again, so a write cannot
	// bounce between nodes while they disagree about who leads.
	forwardedHeader = "Raftkv-Forwarded"
)

// Backend is what the HTTP API needs from the rest of the node. Reads are
// served from local state; writes go through Propose, which returns once the
// command has been applied.
//
// The real server uses Replicated, where Propose returns only after a
// majority of nodes have saved the command, and fails on a follower.
type Backend interface {
	Get(key string) (value string, ok bool)
	Propose(ctx context.Context, cmd store.Command) (store.Result, error)
}

// Direct returns a Backend that applies writes straight to s, in memory only.
// It is a simple backend for tests.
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

// writeFailed reports a write that did not go through. Unexpected errors
// are logged in full, and the client only gets msg.
func writeFailed(w http.ResponseWriter, msg string, err error) {
	var notLeader *raft.NotLeaderError
	switch {
	case errors.As(err, &notLeader) && notLeader.Leader == "":
		reply(w, http.StatusServiceUnavailable, map[string]string{
			"error": "there is no leader right now, an election may be in progress, try again",
		})
	case errors.As(err, &notLeader):
		reply(w, http.StatusServiceUnavailable, map[string]string{
			"error":  "this node is not the leader, send writes to the leader",
			"leader": notLeader.Leader,
		})
	case errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, context.DeadlineExceeded):
		// The command was logged but not committed in time. It may still
		// commit later, or it may be dropped.
		reply(w, http.StatusServiceUnavailable, map[string]string{
			"error": "write not confirmed: it may or may not have been saved, try again",
		})
	default:
		log.Printf("%s: %v", msg, err)
		reply(w, http.StatusInternalServerError, map[string]string{"error": msg})
	}
}

// api serves the key-value HTTP API on one node.
type api struct {
	backend Backend
	peers   map[string]string // node ID -> base URL of the other nodes
	client  *http.Client      // for passing writes on to the leader
}

// New returns the HTTP handler for the key-value API. peers maps the other
// nodes' IDs to their base URLs, such as "node2" -> "http://node2:3000". A
// write that reaches a follower is passed on to the leader found there, so
// clients can send writes to any node. With no peers, a follower refuses
// writes instead.
func New(b Backend, peers map[string]string) http.Handler {
	a := &api{
		backend: b,
		peers:   peers,
		// Long enough for the leader to give up on the write and say so.
		client: &http.Client{Timeout: writeTimeout + time.Second},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", a.get)
	mux.HandleFunc("PUT /kv/{key}", a.put)
	mux.HandleFunc("DELETE /kv/{key}", a.delete)
	return mux
}

func (a *api) get(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	value, ok := a.backend.Get(key)
	if !ok {
		reply(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		return
	}
	reply(w, http.StatusOK, map[string]string{"key": key, "value": value})
}

func (a *api) put(w http.ResponseWriter, r *http.Request) {
	// Keep the body as it came, in case the write has to be passed on.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var req struct {
		Value *string `json:"value"`
	}
	if err != nil || json.Unmarshal(body, &req) != nil || req.Value == nil {
		reply(w, http.StatusBadRequest, map[string]string{"error": "value must be a string"})
		return
	}
	cmd := store.Command{Op: store.OpPut, Key: r.PathValue("key"), Value: *req.Value}
	if _, err := a.propose(r, cmd); err != nil {
		a.forwardOrFail(w, r, body, "could not save", err)
		return
	}
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

func (a *api) delete(w http.ResponseWriter, r *http.Request) {
	res, err := a.propose(r, store.Command{Op: store.OpDelete, Key: r.PathValue("key")})
	if err != nil {
		a.forwardOrFail(w, r, nil, "could not delete", err)
		return
	}
	reply(w, http.StatusOK, map[string]bool{"deleted": res.Existed})
}

func (a *api) propose(r *http.Request, cmd store.Command) (store.Result, error) {
	ctx, cancel := context.WithTimeout(r.Context(), writeTimeout)
	defer cancel()
	return a.backend.Propose(ctx, cmd)
}

// forwardOrFail handles a write the backend did not accept. If this node
// is a follower that knows where the leader is, it sends the same request
// there and passes the leader's answer back to the client. Otherwise it
// reports the error.
func (a *api) forwardOrFail(w http.ResponseWriter, r *http.Request, body []byte, msg string, err error) {
	var notLeader *raft.NotLeaderError
	if !errors.As(err, &notLeader) || r.Header.Get(forwardedHeader) != "" {
		writeFailed(w, msg, err)
		return
	}
	leaderURL, ok := a.peers[notLeader.Leader]
	if !ok {
		writeFailed(w, msg, err)
		return
	}

	req, err := http.NewRequestWithContext(r.Context(), r.Method, leaderURL+r.URL.EscapedPath(), bytes.NewReader(body))
	if err != nil {
		writeFailed(w, msg, err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(forwardedHeader, "1")
	resp, err := a.client.Do(req)
	if err != nil {
		// Maybe the leader never got it, maybe it saved it and the answer
		// was lost: this node cannot tell which.
		log.Printf("passing a write on to leader %s: %v", notLeader.Leader, err)
		reply(w, http.StatusServiceUnavailable, map[string]string{
			"error":  "could not reach the leader: the write may or may not have been saved, try again",
			"leader": notLeader.Leader,
		})
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}
