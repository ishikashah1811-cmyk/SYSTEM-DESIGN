package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Paths of the RPCs. A peer's address is its base URL, such as
// "http://node2:3000", and each RPC is a JSON POST to base URL + path.
const (
	requestVotePath     = "/raft/request-vote"
	appendEntriesPath   = "/raft/append-entries"
	installSnapshotPath = "/raft/install-snapshot"
)

const (
	maxArgsBody     = 16 << 20  // AppendEntries batches must stay under this
	maxSnapshotBody = 512 << 20 // a snapshot holds the whole store
	maxReplyBody    = 64 << 10  // replies are a few fields
)

// HTTPTransport sends RPCs to peers as JSON over HTTP.
type HTTPTransport struct {
	client  *http.Client
	timeout time.Duration
}

var _ Transport = (*HTTPTransport)(nil)

// NewHTTPTransport returns a transport whose RequestVote and AppendEntries
// calls give up after timeout, even if the caller's context allows longer.
// InstallSnapshot, which can carry a lot of data, only stops when its
// context ends. Connections to peers are kept open and reused between
// calls.
func NewHTTPTransport(timeout time.Duration) *HTTPTransport {
	// Go's default transport keeps only 2 idle connections per peer: with
	// more messages on their way to a peer at once, it opens a new
	// connection for each of the others and closes it afterwards, which is
	// slow and can use up the machine's ports.
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = 0 // no limit in total, only per peer
	t.MaxIdleConnsPerHost = 256
	return &HTTPTransport{client: &http.Client{Transport: t}, timeout: timeout}
}

func (t *HTTPTransport) RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	ctx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	return post[RequestVoteReply](ctx, t.client, peer, requestVotePath, args)
}

func (t *HTTPTransport) AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	ctx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	return post[AppendEntriesReply](ctx, t.client, peer, appendEntriesPath, args)
}

func (t *HTTPTransport) InstallSnapshot(ctx context.Context, peer string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	return post[InstallSnapshotReply](ctx, t.client, peer, installSnapshotPath, args)
}

func post[R any](ctx context.Context, client *http.Client, peer, path string, args any) (R, error) {
	var reply R
	body, err := json.Marshal(args)
	if err != nil {
		return reply, err
	}
	url := strings.TrimSuffix(peer, "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return reply, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return reply, fmt.Errorf("raft: %w", err)
	}
	defer func() {
		// Read what is left so the connection can be reused.
		io.Copy(io.Discard, io.LimitReader(resp.Body, maxReplyBody))
		resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return reply, fmt.Errorf("raft: POST %s: %s", url, resp.Status)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxReplyBody)).Decode(&reply); err != nil {
		return reply, fmt.Errorf("raft: POST %s: bad reply: %w", url, err)
	}
	return reply, nil
}

// Receiver answers the RPCs. *Node is the real one; tests can supply
// their own.
type Receiver interface {
	HandleRequestVote(RequestVoteArgs) RequestVoteReply
	HandleAppendEntries(AppendEntriesArgs) AppendEntriesReply
	HandleInstallSnapshot(InstallSnapshotArgs) InstallSnapshotReply
}

var _ Receiver = (*Node)(nil)

// NewHandler returns the HTTP side of the RPCs for r: it decodes each
// request, passes it to r and sends back r's reply. Mount it at /raft/.
func NewHandler(r Receiver) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+requestVotePath, serve(r.HandleRequestVote, maxArgsBody))
	mux.HandleFunc("POST "+appendEntriesPath, serve(r.HandleAppendEntries, maxArgsBody))
	mux.HandleFunc("POST "+installSnapshotPath, serve(r.HandleInstallSnapshot, maxSnapshotBody))
	return mux
}

// StatusHandler serves n's Status as JSON. Mount it at GET /raft/status.
func StatusHandler(n *Node) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(n.Status())
	})
}

func serve[A, R any](handle func(A) R, maxBody int64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var args A
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&args); err != nil {
			http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(handle(args))
	}
}
