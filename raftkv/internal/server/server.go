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
	"strconv"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/raft"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

const (
	maxBody = 1 << 20

	// requestTimeout is how long a write waits to be committed, or a read
	// waits for the leader to confirm it still leads, before the client is
	// told to try again.
	requestTimeout = 5 * time.Second

	// forwardedHeader marks a request that a follower passed on to the
	// leader. A node never passes such a request on again, so it cannot
	// bounce between nodes while they disagree about who leads.
	forwardedHeader = "Raftkv-Forwarded"

	// ClientHeader and SeqHeader name a write so that it can be retried
	// safely: a client picks an ID, numbers its writes 1, 2, 3 and so on,
	// and sends a retry with the same number. A write the cluster already
	// applied is not applied again; the retry gets the first answer.
	ClientHeader = "Raftkv-Client"
	SeqHeader    = "Raftkv-Seq"
)

// Backend is what the HTTP API needs from the rest of the node.
//
// The real server uses Replicated: Get and Propose work only on the leader
// and fail with a *raft.NotLeaderError elsewhere; Propose returns once a
// majority of nodes have saved the command.
type Backend interface {
	// Get returns the latest value of key: it reflects every write that
	// finished before Get was called.
	Get(ctx context.Context, key string) (value string, ok bool, err error)
	// GetLocal returns this node's own copy of key, which may be behind.
	GetLocal(key string) (value string, ok bool)
	Propose(ctx context.Context, cmd store.Command) (store.Result, error)
}

// Direct returns a Backend that reads and writes s directly, in memory
// only. It is a simple backend for tests.
func Direct(s *store.Store) Backend { return direct{s} }

type direct struct{ s *store.Store }

func (d direct) Get(_ context.Context, key string) (string, bool, error) {
	v, ok := d.s.Get(key)
	return v, ok, nil
}

func (d direct) GetLocal(key string) (string, bool) { return d.s.Get(key) }

func (d direct) Propose(_ context.Context, cmd store.Command) (store.Result, error) {
	return d.s.Apply(cmd)
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

// failed reports a request that did not go through. Unexpected errors are
// logged in full, and the client only gets msg.
func failed(w http.ResponseWriter, r *http.Request, msg string, err error) {
	isRead := r.Method == http.MethodGet
	var notLeader *raft.NotLeaderError
	switch {
	case errors.As(err, &notLeader) && notLeader.Leader == "":
		reply(w, http.StatusServiceUnavailable, map[string]string{
			"error": "there is no leader right now, an election may be in progress, try again",
		})
	case errors.As(err, &notLeader):
		reply(w, http.StatusServiceUnavailable, map[string]string{
			"error":  "this node is not the leader, send requests to the leader",
			"leader": notLeader.Leader,
		})
	case isRead && (errors.Is(err, raft.ErrLeadershipLost) || errors.Is(err, context.DeadlineExceeded)):
		// The node could not confirm it still leads, so its data may be
		// out of date: better no answer than a stale one.
		reply(w, http.StatusServiceUnavailable, map[string]string{
			"error": "could not confirm this node is still the leader, try again",
		})
	case errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, context.DeadlineExceeded):
		// The command was logged but not committed in time. It may still
		// commit later, or it may be dropped.
		reply(w, http.StatusServiceUnavailable, map[string]string{
			"error": "write not confirmed: it may or may not have been saved, try again",
		})
	case errors.Is(err, store.ErrStaleRequest):
		reply(w, http.StatusConflict, map[string]string{
			"error": "a later write from this client was already applied, so this one was not",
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
	client  *http.Client      // for passing requests on to the leader
}

// New returns the HTTP handler for the key-value API. peers maps the other
// nodes' IDs to their base URLs, such as "node2" -> "http://node2:3000". A
// request that reaches a follower is passed on to the leader found there,
// so clients can send any request to any node. With no peers, a follower
// refuses them instead.
func New(b Backend, peers map[string]string) http.Handler {
	a := &api{
		backend: b,
		peers:   peers,
		client: &http.Client{
			// Long enough for the leader to give up on the request and say so.
			Timeout:   requestTimeout + time.Second,
			Transport: keepAlive(),
		},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", a.get)
	mux.HandleFunc("PUT /kv/{key}", a.put)
	mux.HandleFunc("DELETE /kv/{key}", a.delete)
	return mux
}

// keepAlive returns a transport that keeps up to 256 connections to the
// leader open for reuse. Go's default keeps only 2: with more requests at
// once, it opens a new connection for most of them and closes it
// afterwards, which is slow and can use up the machine's ports.
func keepAlive() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = 0 // no limit in total, only per peer
	t.MaxIdleConnsPerHost = 256
	return t
}

// get answers with the latest value, from the leader. With ?stale=true it
// answers at once from this node's own copy instead, which is faster and
// works without a leader, but may miss the latest writes.
func (a *api) get(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	var value string
	var ok bool
	if r.URL.Query().Get("stale") == "true" {
		value, ok = a.backend.GetLocal(key)
	} else {
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		var err error
		if value, ok, err = a.backend.Get(ctx, key); err != nil {
			a.forwardOrFail(w, r, nil, "could not read", err)
			return
		}
	}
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
	if !withSession(w, r, &cmd) {
		return
	}
	res, err := a.propose(r, cmd)
	if err != nil {
		a.forwardOrFail(w, r, body, "could not save", err)
		return
	}
	reply(w, http.StatusOK, answer{"ok": true}.duplicate(res))
}

func (a *api) delete(w http.ResponseWriter, r *http.Request) {
	cmd := store.Command{Op: store.OpDelete, Key: r.PathValue("key")}
	if !withSession(w, r, &cmd) {
		return
	}
	res, err := a.propose(r, cmd)
	if err != nil {
		a.forwardOrFail(w, r, nil, "could not delete", err)
		return
	}
	reply(w, http.StatusOK, answer{"deleted": res.Existed}.duplicate(res))
}

// answer is the body of a successful write.
type answer map[string]bool

// duplicate adds "duplicate": true if res is the saved answer to a retry.
func (a answer) duplicate(res store.Result) answer {
	if res.Duplicate {
		a["duplicate"] = true
	}
	return a
}

// withSession copies the request's client ID and sequence number, if it
// has them, into cmd. If they are not valid, it answers 400 and returns
// false.
func withSession(w http.ResponseWriter, r *http.Request, cmd *store.Command) bool {
	client, seq := r.Header.Get(ClientHeader), r.Header.Get(SeqHeader)
	if client == "" && seq == "" {
		return true
	}
	n, err := strconv.ParseUint(seq, 10, 64)
	switch {
	case client == "" || seq == "":
		err = errors.New(ClientHeader + " and " + SeqHeader + " go together")
	case err != nil || n == 0:
		err = errors.New(SeqHeader + " must be a whole number from 1 up")
	case len(client) > store.MaxClientLen:
		err = errors.New(ClientHeader + " is too long")
	}
	if err != nil {
		reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return false
	}
	cmd.Client, cmd.Seq = client, n
	return true
}

func (a *api) propose(r *http.Request, cmd store.Command) (store.Result, error) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	return a.backend.Propose(ctx, cmd)
}

// forwardOrFail handles a request the backend did not accept. If this node
// is a follower that knows where the leader is, it sends the same request
// there and passes the leader's answer back to the client. Otherwise it
// reports the error.
func (a *api) forwardOrFail(w http.ResponseWriter, r *http.Request, body []byte, msg string, err error) {
	var notLeader *raft.NotLeaderError
	if !errors.As(err, &notLeader) || r.Header.Get(forwardedHeader) != "" {
		failed(w, r, msg, err)
		return
	}
	leaderURL, ok := a.peers[notLeader.Leader]
	if !ok {
		failed(w, r, msg, err)
		return
	}

	req, err := http.NewRequestWithContext(r.Context(), r.Method, leaderURL+r.URL.EscapedPath(), bytes.NewReader(body))
	if err != nil {
		failed(w, r, msg, err)
		return
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for _, h := range []string{ClientHeader, SeqHeader} {
		if v := r.Header.Get(h); v != "" {
			req.Header.Set(h, v)
		}
	}
	req.Header.Set(forwardedHeader, "1")
	resp, err := a.client.Do(req)
	if err != nil {
		log.Printf("passing a %s on to leader %s: %v", r.Method, notLeader.Leader, err)
		answer := "could not reach the leader, try again"
		if r.Method != http.MethodGet {
			// Maybe the leader never got the write, maybe it saved it and
			// the answer was lost: this node cannot tell which.
			answer = "could not reach the leader: the write may or may not have been saved, try again"
		}
		reply(w, http.StatusServiceUnavailable, map[string]string{"error": answer, "leader": notLeader.Leader})
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}
