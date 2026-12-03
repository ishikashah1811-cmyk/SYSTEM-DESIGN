package raft

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// echoReceiver remembers the last args it got and builds its replies from
// them, so a test can check both directions survived the trip over HTTP.
type echoReceiver struct {
	mu   sync.Mutex
	vote RequestVoteArgs
	app  AppendEntriesArgs
	snap InstallSnapshotArgs
}

func (e *echoReceiver) HandleRequestVote(a RequestVoteArgs) RequestVoteReply {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.vote = a
	return RequestVoteReply{Term: a.Term + 1, VoteGranted: true}
}

func (e *echoReceiver) HandleAppendEntries(a AppendEntriesArgs) AppendEntriesReply {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.app = a
	return AppendEntriesReply{Term: a.Term, Success: len(a.Entries) > 0}
}

func (e *echoReceiver) HandleInstallSnapshot(a InstallSnapshotArgs) InstallSnapshotReply {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.snap = a
	return InstallSnapshotReply{Term: a.Term, Success: true}
}

func TestHTTPRoundTrip(t *testing.T) {
	recv := &echoReceiver{}
	peer := httptest.NewServer(NewHandler(recv))
	defer peer.Close()
	tr := NewHTTPTransport(time.Second)
	ctx := context.Background()

	vote := RequestVoteArgs{Term: 3, CandidateID: "node1", LastLogIndex: 7, LastLogTerm: 2}
	vr, err := tr.RequestVote(ctx, peer.URL, vote)
	if err != nil {
		t.Fatal(err)
	}
	if recv.vote != vote {
		t.Fatalf("peer got %+v, want %+v", recv.vote, vote)
	}
	if want := (RequestVoteReply{Term: 4, VoteGranted: true}); vr != want {
		t.Fatalf("reply %+v, want %+v", vr, want)
	}

	app := AppendEntriesArgs{
		Term: 3, LeaderID: "node1", PrevLogIndex: 7, PrevLogTerm: 2, LeaderCommit: 6,
		Entries: []LogEntry{{Term: 3, Command: json.RawMessage(`{"op":"put","key":"name","value":"Ishika"}`)}},
	}
	ar, err := tr.AppendEntries(ctx, peer.URL+"/", app) // a trailing slash is fine
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(recv.app, app) {
		t.Fatalf("peer got %+v, want %+v", recv.app, app)
	}
	if want := (AppendEntriesReply{Term: 3, Success: true}); ar != want {
		t.Fatalf("reply %+v, want %+v", ar, want)
	}

	snap := InstallSnapshotArgs{Term: 4, LeaderID: "node1", Snapshot: Snapshot{
		Index: 40, Term: 3, Data: json.RawMessage(`{"name":"Ishika"}`),
	}}
	sr, err := tr.InstallSnapshot(ctx, peer.URL, snap)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(recv.snap, snap) {
		t.Fatalf("peer got %+v, want %+v", recv.snap, snap)
	}
	if want := (InstallSnapshotReply{Term: 4, Success: true}); sr != want {
		t.Fatalf("reply %+v, want %+v", sr, want)
	}
}

func TestHTTPFailures(t *testing.T) {
	tr := NewHTTPTransport(time.Second)
	args := RequestVoteArgs{Term: 1, CandidateID: "node1"}

	t.Run("peer down", func(t *testing.T) {
		peer := httptest.NewServer(NewHandler(&echoReceiver{}))
		peer.Close()
		if _, err := tr.RequestVote(context.Background(), peer.URL, args); err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("peer too slow", func(t *testing.T) {
		release := make(chan struct{})
		peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-release // does not answer until the test is over
		}))
		defer peer.Close()
		defer close(release) // runs first, so Close does not wait forever
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		start := time.Now()
		if _, err := tr.RequestVote(ctx, peer.URL, args); err == nil {
			t.Fatal("expected an error")
		}
		if waited := time.Since(start); waited > 500*time.Millisecond {
			t.Fatalf("gave up after %s, want about 20ms", waited)
		}
	})

	t.Run("error status", func(t *testing.T) {
		peer := httptest.NewServer(http.NotFoundHandler())
		defer peer.Close()
		_, err := tr.AppendEntries(context.Background(), peer.URL, AppendEntriesArgs{})
		if err == nil || !strings.Contains(err.Error(), "404") {
			t.Fatalf("got %v, want a 404 error", err)
		}
	})
}

func TestHandlerRejectsBadRequests(t *testing.T) {
	h := NewHandler(&echoReceiver{})
	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"POST", requestVotePath, `not json`, http.StatusBadRequest},
		{"POST", appendEntriesPath, `{"term":"three"}`, http.StatusBadRequest},
		{"GET", requestVotePath, ``, http.StatusMethodNotAllowed},
		{"POST", "/raft/unknown", `{}`, http.StatusNotFound},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if w.Code != tc.want {
			t.Errorf("%s %s %q: got %d, want %d", tc.method, tc.path, tc.body, w.Code, tc.want)
		}
	}
}

// TestThreeNodesOverHTTP runs three real nodes, each behind its own HTTP
// server, and lets them elect a leader over HTTP. It replicates a command to
// all three, then shuts the leader down and waits for the other two to
// elect a new one, which still has the command. Run with -v to watch.
func TestThreeNodesOverHTTP(t *testing.T) {
	ids := []string{"node1", "node2", "node3"}
	nodes := map[string]*Node{}
	servers := map[string]*httptest.Server{}
	apps := map[string]*recorder{}
	for _, id := range ids {
		cfg := Config{
			ID:                 id,
			HeartbeatInterval:  20 * time.Millisecond,
			ElectionTimeoutMin: 100 * time.Millisecond,
			ElectionTimeoutMax: 200 * time.Millisecond,
		}
		apps[id] = &recorder{}
		n := mustNode(NewNode(cfg, NewHTTPTransport(cfg.ElectionTimeoutMin), &memStorage{}, State{}, apps[id]))
		mux := http.NewServeMux()
		mux.Handle("/raft/", NewHandler(n))
		mux.Handle("GET /raft/status", StatusHandler(n))
		nodes[id], servers[id] = n, httptest.NewServer(mux)
	}
	for _, id := range ids {
		for _, other := range ids {
			if other != id {
				nodes[id].cfg.Peers = append(nodes[id].cfg.Peers, servers[other].URL)
			}
		}
	}
	for _, id := range ids {
		nodes[id].Start()
	}
	defer func() {
		for _, id := range ids {
			nodes[id].Stop()
			servers[id].Close()
		}
	}()

	first := waitForLeader(t, nodes["node1"], nodes["node2"], nodes["node3"])
	t.Logf("%s is leader of term %d", first.ID, first.Term)

	resp, err := http.Get(servers[first.ID].URL + "/raft/status")
	if err != nil {
		t.Fatal(err)
	}
	var status struct {
		ID, Role, Leader string
		Term             int
	}
	json.NewDecoder(resp.Body).Decode(&status)
	resp.Body.Close()
	if status.ID != first.ID || status.Role != "leader" || status.Term != first.Term {
		t.Fatalf("GET /raft/status = %+v, want leader %s of term %d", status, first.ID, first.Term)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := json.RawMessage(`{"op":"put","key":"k","value":"v"}`)
	if _, err := nodes[first.ID].Propose(ctx, cmd); err != nil {
		t.Fatalf("propose on the leader: %v", err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		done := true
		for _, id := range ids {
			done = done && len(apps[id].list()) == 1
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the command did not reach every node")
		}
	}
	for _, id := range ids {
		if got := apps[id].list(); got[0] != string(cmd) {
			t.Fatalf("%s applied %s, want %s", id, got[0], cmd)
		}
	}
	t.Logf("all three nodes applied %s", cmd)

	t.Logf("shutting down %s", first.ID)
	nodes[first.ID].Stop()
	servers[first.ID].Close()
	var rest []*Node
	for _, id := range ids {
		if id != first.ID {
			rest = append(rest, nodes[id])
		}
	}
	next := waitForLeader(t, rest...)
	t.Logf("%s is leader of term %d", next.ID, next.Term)
	if next.Term <= first.Term {
		t.Fatalf("new leader %+v should be in a later term than %+v", next, first)
	}
	if s := nodes[next.ID].Status(); s.LastIndex < 2 {
		t.Fatalf("new leader's log is missing the command: %+v", s)
	}
}
