package server

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/raft"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

// send makes a real HTTP request and returns the status and body.
func send(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestFollowerForwardsRequests(t *testing.T) {
	kv := store.New()
	leader := httptest.NewServer(New(Direct(kv), nil))
	defer leader.Close()
	follower := httptest.NewServer(New(errBackend{&raft.NotLeaderError{Leader: "node1"}},
		map[string]string{"node1": leader.URL}))
	defer follower.Close()

	// A key with an escaped slash must reach the leader as the same key.
	url := follower.URL + "/kv/a%2Fb"
	if code, body := send(t, "PUT", url, `{"value":"v"}`); code != http.StatusOK {
		t.Fatalf("put through the follower: %d %s", code, body)
	}
	if v, ok := kv.Get("a/b"); !ok || v != "v" {
		t.Fatalf("leader has %q, %v; want v", v, ok)
	}
	if code, body := send(t, "GET", url, ""); code != http.StatusOK || !strings.Contains(body, `"value":"v"`) {
		t.Fatalf("get through the follower: %d %s", code, body)
	}
	// A stale read is answered from the follower's own copy.
	if code, body := send(t, "GET", url+"?stale=true", ""); code != http.StatusNotFound {
		t.Fatalf("stale get on the follower: %d %s, want 404 from its empty copy", code, body)
	}
	if code, body := send(t, "DELETE", url, ""); code != http.StatusOK || !strings.Contains(body, `"deleted":true`) {
		t.Fatalf("delete through the follower: %d %s", code, body)
	}
	// Bad requests are refused by the follower, not passed on.
	if code, _ := send(t, "PUT", url, `{"value":5}`); code != http.StatusBadRequest {
		t.Fatalf("bad put: got %d, want 400", code)
	}
}

func TestWriteIsForwardedOnlyOnce(t *testing.T) {
	// a and b each believe the other is the leader, as can happen for a
	// moment during an election. The write must not bounce between them.
	var a, b *httptest.Server
	a = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		New(errBackend{&raft.NotLeaderError{Leader: "b"}}, map[string]string{"b": b.URL}).ServeHTTP(w, r)
	}))
	defer a.Close()
	b = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		New(errBackend{&raft.NotLeaderError{Leader: "a"}}, map[string]string{"a": a.URL}).ServeHTTP(w, r)
	}))
	defer b.Close()

	code, body := send(t, "PUT", a.URL+"/kv/k", `{"value":"v"}`)
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "not the leader") {
		t.Fatalf("got %d %s, want 503 from the second node", code, body)
	}
}

func TestLeaderUnreachable(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close() // nothing listens at this URL any more
	h := New(errBackend{&raft.NotLeaderError{Leader: "node1"}}, map[string]string{"node1": gone.URL})
	w := do(h, "PUT", `{"value":"x"}`)
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "could not reach the leader: the write may or may not") {
		t.Fatalf("put: got %d %s, want 503", w.Code, w.Body.String())
	}
	w = do(h, "GET", "")
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "could not reach the leader, try again") {
		t.Fatalf("get: got %d %s, want 503", w.Code, w.Body.String())
	}
}

// startCluster starts three nodes, each with its own store and HTTP API on
// a real port. It returns their IDs, a function giving each one's URL, and
// their stores. Everything stops when the test ends.
func startCluster(t *testing.T) ([]string, func(string) string, map[string]*store.Store) {
	t.Helper()
	ids := []string{"node1", "node2", "node3"}
	servers := map[string]*httptest.Server{}
	for _, id := range ids {
		servers[id] = httptest.NewUnstartedServer(nil) // its URL is known before it starts
	}
	url := func(id string) string { return "http://" + servers[id].Listener.Addr().String() }

	stores := map[string]*store.Store{}
	for _, id := range ids {
		peers := map[string]string{}
		var peerURLs []string
		for _, other := range ids {
			if other != id {
				peers[other] = url(other)
				peerURLs = append(peerURLs, url(other))
			}
		}
		cfg := raft.Config{
			ID:                 id,
			Peers:              peerURLs,
			HeartbeatInterval:  20 * time.Millisecond,
			ElectionTimeoutMin: 100 * time.Millisecond,
			ElectionTimeoutMax: 200 * time.Millisecond,
		}
		stores[id] = store.New()
		node, err := raft.NewNode(cfg, raft.NewHTTPTransport(cfg.ElectionTimeoutMin), memStorage{}, raft.State{}, StateMachine(stores[id]))
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.Handle("/kv/", New(Replicated(stores[id], node), peers))
		mux.Handle("/raft/", raft.NewHandler(node))
		servers[id].Config.Handler = mux
		servers[id].Start()
		node.Start()
		t.Cleanup(servers[id].Close)
		t.Cleanup(node.Stop)
	}
	return ids, url, stores
}

// TestAnyNodeServesLatestData runs three real nodes, each with the
// key-value API and Raft on one HTTP server, and sends writes and reads to
// every one of them.
func TestAnyNodeServesLatestData(t *testing.T) {
	ids, url, stores := startCluster(t)

	// Until a leader is elected, writes fail. Then every node accepts them.
	deadline := time.Now().Add(5 * time.Second)
	for {
		code, body := send(t, "PUT", url("node1")+"/kv/first", `{"value":"x"}`)
		if code == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no write accepted after 5s: %d %s", code, body)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i, id := range ids {
		key := fmt.Sprintf("%s/kv/k%d", url(id), i)
		if code, body := send(t, "PUT", key, fmt.Sprintf(`{"value":"from %s"}`, id)); code != http.StatusOK {
			t.Fatalf("put on %s: %d %s", id, code, body)
		}
	}

	// A read sent to any node right after a write, through any node, sees
	// that write. Reading a follower's own copy could miss it.
	for i := range 30 {
		writeTo, readFrom := ids[i%3], ids[(i+1)%3]
		value := fmt.Sprintf(`{"value":"v%d"}`, i)
		if code, body := send(t, "PUT", url(writeTo)+"/kv/latest", value); code != http.StatusOK {
			t.Fatalf("put on %s: %d %s", writeTo, code, body)
		}
		if code, body := send(t, "GET", url(readFrom)+"/kv/latest", ""); code != http.StatusOK || !strings.Contains(body, fmt.Sprintf(`"v%d"`, i)) {
			t.Fatalf("read on %s right after writing v%d on %s: %d %s", readFrom, i, writeTo, code, body)
		}
	}

	// Every write reaches every node's store.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		done := true
		for _, id := range ids {
			for i, from := range ids {
				v, _ := stores[id].Get(fmt.Sprintf("k%d", i))
				done = done && v == "from "+from
			}
		}
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("not every node has every write after 5s")
		}
	}
}

// memStorage keeps nothing: these nodes are never restarted.
type memStorage struct{}

func (memStorage) SaveTermAndVote(int, string) error      { return nil }
func (memStorage) SaveEntries(int, []raft.LogEntry) error { return nil }
func (memStorage) SaveAll(raft.State) error               { return nil }
