package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/raft"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

func do(h http.Handler, method, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, "/kv/name", strings.NewReader(body)))
	return w
}

func TestPutGetDelete(t *testing.T) {
	h := New(Direct(store.New()), nil)

	if w := do(h, "PUT", `{"value":"ishika"}`); w.Code != http.StatusOK {
		t.Fatalf("put: got %d", w.Code)
	}
	if w := do(h, "GET", ""); !strings.Contains(w.Body.String(), "ishika") {
		t.Fatalf("get: got %s", w.Body.String())
	}
	if w := do(h, "DELETE", ""); !strings.Contains(w.Body.String(), `"deleted":true`) {
		t.Fatalf("delete: got %s", w.Body.String())
	}
	if w := do(h, "GET", ""); w.Code != http.StatusNotFound {
		t.Fatalf("get after delete: got %d", w.Code)
	}
	if w := do(h, "DELETE", ""); !strings.Contains(w.Body.String(), `"deleted":false`) {
		t.Fatalf("second delete: got %s", w.Body.String())
	}
}

func TestPutRejectsBadBody(t *testing.T) {
	h := New(Direct(store.New()), nil)
	for _, body := range []string{``, `not json`, `{}`, `{"value":null}`, `{"value":5}`} {
		if w := do(h, "PUT", body); w.Code != http.StatusBadRequest {
			t.Errorf("PUT %q: got %d, want 400", body, w.Code)
		}
	}
}

// failingBackend fails every write, as when the disk is full.
type failingBackend struct{}

func (failingBackend) Get(context.Context, string) (string, bool, error) { return "", false, nil }
func (failingBackend) GetLocal(string) (string, bool)                    { return "", false }

func (failingBackend) Propose(context.Context, store.Command) (store.Result, error) {
	return store.Result{}, errors.New("write raft.log: no space left on device")
}

func TestFailedWriteIs500(t *testing.T) {
	h := New(failingBackend{}, nil)
	w := do(h, "PUT", `{"value":"x"}`)
	if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "could not save") {
		t.Fatalf("put: got %d %s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "no space") {
		t.Fatal("disk error details leaked to the client")
	}
	if w := do(h, "DELETE", ""); w.Code != http.StatusInternalServerError {
		t.Fatalf("delete: got %d, want 500", w.Code)
	}
}

// errBackend fails every read and write with err. Its own copy of the
// data, for stale reads, has one key: "local".
type errBackend struct{ err error }

func (b errBackend) Get(context.Context, string) (string, bool, error) { return "", false, b.err }

func (errBackend) GetLocal(key string) (string, bool) { return "local value", key == "local" }

func (b errBackend) Propose(context.Context, store.Command) (store.Result, error) {
	return store.Result{}, b.err
}

func TestFollowerWithoutPeersRefusesWrites(t *testing.T) {
	h := New(errBackend{&raft.NotLeaderError{Leader: "node2"}}, nil)
	w := do(h, "PUT", `{"value":"x"}`)
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), `"leader":"node2"`) {
		t.Fatalf("put on a follower: got %d %s, want 503 naming node2", w.Code, w.Body.String())
	}
	h = New(errBackend{&raft.NotLeaderError{}}, nil)
	if w := do(h, "PUT", `{"value":"x"}`); w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "no leader") {
		t.Fatalf("put with no leader: got %d %s, want 503", w.Code, w.Body.String())
	}
}

func TestUnconfirmedWriteIs503(t *testing.T) {
	for _, err := range []error{raft.ErrLeadershipLost, context.DeadlineExceeded} {
		w := do(New(errBackend{err}, nil), "DELETE", "")
		if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "may or may not") {
			t.Errorf("%v: got %d %s, want 503", err, w.Code, w.Body.String())
		}
	}
}

func TestUnconfirmedReadIs503(t *testing.T) {
	for _, err := range []error{raft.ErrLeadershipLost, context.DeadlineExceeded} {
		w := do(New(errBackend{err}, nil), "GET", "")
		if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "could not confirm") {
			t.Errorf("%v: got %d %s, want 503", err, w.Code, w.Body.String())
		}
	}
}

func TestStaleReadUsesLocalCopy(t *testing.T) {
	// This backend cannot confirm anything, but its own copy still answers.
	h := New(errBackend{context.DeadlineExceeded}, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/kv/local?stale=true", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "local value") {
		t.Fatalf("stale read: got %d %s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/kv/other?stale=true", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("stale read of a missing key: got %d %s", w.Code, w.Body.String())
	}
}

// startSolo starts a one-node Raft cluster on the log file at path and
// returns its HTTP handler once it is leader and has applied its log. It
// takes a snapshot every 2 entries.
func startSolo(t *testing.T, path string) (http.Handler, *raft.Node, func()) {
	t.Helper()
	storage, saved, err := raft.OpenFileStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	kv := store.New()
	node, err := raft.NewNode(raft.Config{
		ID:                 "solo",
		HeartbeatInterval:  10 * time.Millisecond,
		ElectionTimeoutMin: 50 * time.Millisecond,
		ElectionTimeoutMax: 100 * time.Millisecond,
		SnapshotThreshold:  2,
	}, nil, storage, saved, StateMachine(kv))
	if err != nil {
		t.Fatal(err)
	}
	node.Start()
	stop := func() {
		node.Stop()
		storage.Close()
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if s := node.Status(); s.Role == raft.Leader && s.CommitIndex == s.LastIndex {
			break
		}
		if time.Now().After(deadline) {
			stop()
			t.Fatalf("node never became leader: %+v", node.Status())
		}
	}
	return New(Replicated(kv, node), nil), node, stop
}

func TestReplicatedBackend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.log")
	h, node, stop := startSolo(t, path)
	if w := do(h, "PUT", `{"value":"ishika"}`); w.Code != http.StatusOK {
		t.Fatalf("put: got %d %s", w.Code, w.Body.String())
	}
	if w := do(h, "GET", ""); !strings.Contains(w.Body.String(), "ishika") {
		t.Fatalf("get: got %s", w.Body.String())
	}

	// A command the store would reject never reaches the log.
	before := node.Status().LastIndex
	if _, err := Replicated(store.New(), node).Propose(context.Background(), store.Command{Op: "append", Key: "k"}); err == nil {
		t.Fatal("bad command accepted")
	}
	if after := node.Status().LastIndex; after != before {
		t.Fatalf("bad command was logged: last index %d -> %d", before, after)
	}
	stop()

	// After a restart the store is rebuilt from the snapshot and the log.
	h, node, stop = startSolo(t, path)
	defer stop()
	if s := node.Status(); s.SnapshotIndex == 0 {
		t.Fatalf("restarted without a snapshot: %+v", s)
	}
	if w := do(h, "GET", ""); !strings.Contains(w.Body.String(), "ishika") {
		t.Fatalf("get after restart: got %d %s", w.Code, w.Body.String())
	}
	if w := do(h, "DELETE", ""); !strings.Contains(w.Body.String(), `"deleted":true`) {
		t.Fatalf("delete after restart: got %s", w.Body.String())
	}
}
