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
// server, and has every node send both RPCs to every other node.
// Run with -v to see the messages.
func TestThreeNodesOverHTTP(t *testing.T) {
	ids := []string{"node1", "node2", "node3"}
	nodes := map[string]*Node{}
	urls := map[string]string{}
	for _, id := range ids {
		nodes[id] = NewNode(Config{ID: id}, NewHTTPTransport(time.Second))
		srv := httptest.NewServer(NewHandler(nodes[id]))
		defer srv.Close()
		urls[id] = srv.URL
	}

	ctx := context.Background()
	for _, from := range ids {
		for _, to := range ids {
			if from == to {
				continue
			}
			vr, err := nodes[from].transport.RequestVote(ctx, urls[to], RequestVoteArgs{Term: 1, CandidateID: from})
			if err != nil {
				t.Fatalf("%s -> %s RequestVote: %v", from, to, err)
			}
			t.Logf("%s -> %s  RequestVote{term 1}    reply %+v", from, to, vr)

			ar, err := nodes[from].transport.AppendEntries(ctx, urls[to], AppendEntriesArgs{Term: 1, LeaderID: from})
			if err != nil {
				t.Fatalf("%s -> %s AppendEntries: %v", from, to, err)
			}
			t.Logf("%s -> %s  AppendEntries{term 1}  reply %+v", from, to, ar)
		}
	}
}
