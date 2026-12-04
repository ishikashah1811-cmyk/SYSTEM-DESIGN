package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/server"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

// node is one fake cluster node: the real HTTP API over a store, with a
// hook that can interfere with each request before it is served.
type node struct {
	*httptest.Server
	kv   *store.Store
	mu   sync.Mutex
	seen []http.Header // the headers of every request, in order
	// hook, if set, sees each request first. It returns true if it
	// answered the request itself.
	hook func(w http.ResponseWriter, r *http.Request, n int) bool
}

func newNode(t *testing.T) *node {
	n := &node{kv: store.New()}
	api := server.New(server.Direct(n.kv), nil)
	n.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.mu.Lock()
		n.seen = append(n.seen, r.Header.Clone())
		count, hook := len(n.seen), n.hook
		n.mu.Unlock()
		if hook != nil && hook(w, r, count) {
			return
		}
		api.ServeHTTP(w, r)
	}))
	t.Cleanup(n.Close)
	return n
}

func (n *node) requests() []http.Header {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]http.Header(nil), n.seen...)
}

func unavailable(w http.ResponseWriter) {
	w.WriteHeader(http.StatusServiceUnavailable)
	w.Write([]byte(`{"error":"there is no leader right now, an election may be in progress, try again"}`))
}

func TestHeadersMatchTheServer(t *testing.T) {
	if clientHeader != server.ClientHeader || seqHeader != server.SeqHeader {
		t.Fatalf("client sends %s and %s, server reads %s and %s", clientHeader, seqHeader, server.ClientHeader, server.SeqHeader)
	}
}

func TestPutGetDelete(t *testing.T) {
	n := newNode(t)
	c := New(n.URL)
	ctx := context.Background()

	if err := c.Put(ctx, "a/b c", "v"); err != nil {
		t.Fatal(err)
	}
	if v, ok := n.kv.Get("a/b c"); !ok || v != "v" {
		t.Fatalf("store has %q, %v; a key with a slash and a space must arrive unchanged", v, ok)
	}
	if v, ok, err := c.Get(ctx, "a/b c"); err != nil || !ok || v != "v" {
		t.Fatalf("Get = %q, %v, %v", v, ok, err)
	}
	if existed, err := c.Delete(ctx, "a/b c"); err != nil || !existed {
		t.Fatalf("Delete = %v, %v", existed, err)
	}
	if _, ok, err := c.Get(ctx, "a/b c"); err != nil || ok {
		t.Fatalf("Get after delete: ok %v, err %v", ok, err)
	}
	if existed, err := c.Delete(ctx, "a/b c"); err != nil || existed {
		t.Fatalf("second Delete = %v, %v", existed, err)
	}
}

func TestWritesAreNumbered(t *testing.T) {
	n := newNode(t)
	c := New(n.URL)
	for range 3 {
		if err := c.Put(context.Background(), "k", "v"); err != nil {
			t.Fatal(err)
		}
	}
	c.Get(context.Background(), "k")
	reqs := n.requests()
	for i, h := range reqs[:3] {
		if h.Get(clientHeader) != c.ID() || h.Get(seqHeader) != []string{"1", "2", "3"}[i] {
			t.Fatalf("write %d sent %s=%q %s=%q", i+1, clientHeader, h.Get(clientHeader), seqHeader, h.Get(seqHeader))
		}
	}
	if h := reqs[3]; h.Get(clientHeader) != "" || h.Get(seqHeader) != "" {
		t.Fatal("a read carries no write number")
	}
	if other := New(n.URL); other.ID() == c.ID() {
		t.Fatal("two clients got the same ID")
	}
}

func TestRetryAfterLostReply(t *testing.T) {
	n := newNode(t)
	c := New(n.URL)
	// The first try is applied, then another client writes the same key,
	// and then the answer to the first try is lost.
	n.hook = func(w http.ResponseWriter, r *http.Request, count int) bool {
		if count != 1 {
			return false
		}
		server.New(server.Direct(n.kv), nil).ServeHTTP(httptest.NewRecorder(), r)
		n.kv.Apply(store.Command{Op: store.OpPut, Key: "x", Value: "from someone else"})
		panic(http.ErrAbortHandler) // drops the connection without an answer
	}
	if err := c.Put(context.Background(), "x", "mine"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if v, _ := n.kv.Get("x"); v != "from someone else" {
		t.Fatalf("x = %q: the retry was applied again over a later write", v)
	}
	if s := c.Stats(); s.Retries != 1 || s.Duplicates != 1 {
		t.Fatalf("stats %+v, want 1 retry that found the write already applied", s)
	}
	reqs := n.requests()
	if len(reqs) != 2 || reqs[0].Get(seqHeader) != reqs[1].Get(seqHeader) {
		t.Fatalf("the retry must repeat the write's number: %d requests", len(reqs))
	}
}

func TestTriesTheNextNode(t *testing.T) {
	down := newNode(t)
	down.Close() // nothing listens there any more
	noLeader := newNode(t)
	noLeader.hook = func(w http.ResponseWriter, _ *http.Request, _ int) bool { unavailable(w); return true }
	up := newNode(t)

	c := New(down.URL, noLeader.URL, up.URL)
	if err := c.Put(context.Background(), "k", "v"); err != nil {
		t.Fatal(err)
	}
	if v, _ := up.kv.Get("k"); v != "v" {
		t.Fatal("the write did not reach the node that works")
	}
	// The next request starts with the node that worked.
	if _, _, err := c.Get(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}
	if got := len(noLeader.requests()); got != 1 {
		t.Fatalf("the node without a leader got %d requests, want 1", got)
	}
	if s := c.Stats(); s.Retries != 2 {
		t.Fatalf("%d retries, want 2", s.Retries)
	}
}

func TestRetriesUntilALeaderIsElected(t *testing.T) {
	n := newNode(t)
	n.hook = func(w http.ResponseWriter, _ *http.Request, count int) bool {
		if count <= 3 {
			unavailable(w)
			return true
		}
		return false
	}
	c := New(n.URL)
	if err := c.Put(context.Background(), "k", "v"); err != nil {
		t.Fatal(err)
	}
	for i, h := range n.requests() {
		if h.Get(seqHeader) != "1" {
			t.Fatalf("try %d sent write number %q, want 1 every time", i+1, h.Get(seqHeader))
		}
	}
}

func TestRetriesGatewayErrors(t *testing.T) {
	// A proxy between a follower and the leader answers 502 or 504 when it
	// cannot reach the leader. The write may not have arrived: retry it.
	n := newNode(t)
	n.hook = func(w http.ResponseWriter, _ *http.Request, count int) bool {
		switch count {
		case 1:
			w.WriteHeader(http.StatusBadGateway)
		case 2:
			w.WriteHeader(http.StatusGatewayTimeout)
		default:
			return false
		}
		return true
	}
	if err := New(n.URL).Put(context.Background(), "k", "v"); err != nil {
		t.Fatal(err)
	}
	if v, _ := n.kv.Get("k"); v != "v" {
		t.Fatal("the write never arrived")
	}
}

func TestGivesUp(t *testing.T) {
	n := newNode(t)
	n.hook = func(w http.ResponseWriter, _ *http.Request, _ int) bool { unavailable(w); return true }
	c := New(n.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.Put(ctx, "k", "v")
	if !errors.Is(err, ErrUnconfirmed) {
		t.Fatalf("Put: got %v, want ErrUnconfirmed", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("gave up after %v, want soon after the context ended", elapsed)
	}
	if _, _, err := c.Get(ctx, "k"); err == nil {
		t.Fatal("Get with no node answering succeeded")
	}

	// Without a deadline, RetryFor is the limit.
	c.RetryFor = 50 * time.Millisecond
	if err := c.Put(context.Background(), "k", "v"); !errors.Is(err, ErrUnconfirmed) {
		t.Fatalf("Put: got %v, want ErrUnconfirmed", err)
	}
	// The next write gets a new number: the one given up on may still be
	// applied, and must not be mistaken for this one.
	reqs := n.requests()
	if last := reqs[len(reqs)-1].Get(seqHeader); last != "2" {
		t.Fatalf("second write sent number %q, want 2", last)
	}
}

func TestRefusalIsNotRetried(t *testing.T) {
	n := newNode(t)
	n.hook = func(w http.ResponseWriter, _ *http.Request, _ int) bool {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"error":"value must be a string"}`))
		return true
	}
	c := New(n.URL)
	err := c.Put(context.Background(), "k", "v")
	var se *StatusError
	if !errors.As(err, &se) || se.Status != http.StatusBadRequest || se.Message != "value must be a string" {
		t.Fatalf("got %v, want a 400 StatusError", err)
	}
	if got := len(n.requests()); got != 1 {
		t.Fatalf("%d tries, want 1: a refused request does not get better by retrying", got)
	}
}

func TestConcurrentWrites(t *testing.T) {
	n := newNode(t)
	c := New(n.URL)
	var wg sync.WaitGroup
	var failed atomic.Int64
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if c.Put(context.Background(), "k", "v") != nil {
				failed.Add(1)
			}
		}()
	}
	wg.Wait()
	if failed.Load() != 0 {
		t.Fatalf("%d writes failed", failed.Load())
	}
	// One write at a time, so the numbers arrive in order.
	for i, h := range n.requests() {
		if want := i + 1; h.Get(seqHeader) != strconv.Itoa(want) {
			t.Fatalf("request %d had number %s, want %d", i+1, h.Get(seqHeader), want)
		}
	}
}
