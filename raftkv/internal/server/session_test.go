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

// write sends a PUT (when value is not empty) or a DELETE of key to url,
// as write seq of client, and returns the status and body.
func write(t *testing.T, url, key, value, client string, seq int) (int, string) {
	t.Helper()
	method, body := http.MethodDelete, ""
	if value != "" {
		method, body = http.MethodPut, fmt.Sprintf(`{"value":%q}`, value)
	}
	req, err := http.NewRequest(method, url+"/kv/"+key, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(ClientHeader, client)
	req.Header.Set(SeqHeader, fmt.Sprint(seq))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestRetriedWriteIsNotAppliedAgain(t *testing.T) {
	srv := httptest.NewServer(New(Direct(store.New()), nil))
	defer srv.Close()

	if code, body := write(t, srv.URL, "x", "from alice", "alice", 1); code != http.StatusOK || strings.Contains(body, "duplicate") {
		t.Fatalf("first write: %d %s", code, body)
	}
	write(t, srv.URL, "x", "from bob", "bob", 1)

	// Alice's answer was lost, so she sends the same write again.
	if code, body := write(t, srv.URL, "x", "from alice", "alice", 1); code != http.StatusOK || !strings.Contains(body, `"duplicate":true`) {
		t.Fatalf("retry: got %d %s, want 200 marked duplicate", code, body)
	}
	if code, body := send(t, "GET", srv.URL+"/kv/x", ""); !strings.Contains(body, "from bob") {
		t.Fatalf("x after the retry: %d %s, want Bob's write to stand", code, body)
	}

	// A write older than the client's latest is refused.
	write(t, srv.URL, "x", "alice again", "alice", 2)
	if code, body := write(t, srv.URL, "x", "from alice", "alice", 1); code != http.StatusConflict {
		t.Fatalf("stale write: got %d %s, want 409", code, body)
	}
	if _, body := send(t, "GET", srv.URL+"/kv/x", ""); !strings.Contains(body, "alice again") {
		t.Fatalf("x after the stale write: %s", body)
	}
}

func TestRetriedDeleteGetsTheFirstAnswer(t *testing.T) {
	srv := httptest.NewServer(New(Direct(store.New()), nil))
	defer srv.Close()
	send(t, "PUT", srv.URL+"/kv/k", `{"value":"v"}`)

	for i, want := range []string{`{"deleted":true}`, `{"deleted":true,"duplicate":true}`} {
		code, body := write(t, srv.URL, "k", "", "c", 1)
		if code != http.StatusOK || strings.TrimSpace(body) != want {
			t.Fatalf("delete, try %d: got %d %s, want %s", i+1, code, body, want)
		}
	}
}

func TestBadSessionHeaders(t *testing.T) {
	h := New(Direct(store.New()), nil)
	long := strings.Repeat("x", store.MaxClientLen+1)
	for _, headers := range [][2]string{
		{"c", ""},    // a client ID without a number
		{"", "1"},    // a number without a client ID
		{"c", "0"},   // numbers start at 1
		{"c", "-1"},  // not a whole number
		{"c", "one"}, // not a number
		{long, "1"},  // client ID too long
	} {
		for _, method := range []string{"PUT", "DELETE"} {
			r := httptest.NewRequest(method, "/kv/k", strings.NewReader(`{"value":"v"}`))
			if headers[0] != "" {
				r.Header.Set(ClientHeader, headers[0])
			}
			if headers[1] != "" {
				r.Header.Set(SeqHeader, headers[1])
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusBadRequest {
				t.Errorf("%s with %s=%.10q %s=%q: got %d, want 400", method, ClientHeader, headers[0], SeqHeader, headers[1], w.Code)
			}
		}
	}
}

func TestForwardedWriteKeepsItsSession(t *testing.T) {
	kv := store.New()
	leader := httptest.NewServer(New(Direct(kv), nil))
	defer leader.Close()
	follower := httptest.NewServer(New(errBackend{&raft.NotLeaderError{Leader: "node1"}},
		map[string]string{"node1": leader.URL}))
	defer follower.Close()

	// The first try goes to the leader, the retry through the follower:
	// the leader must still see that it is the same write.
	write(t, leader.URL, "k", "v", "c", 1)
	code, body := write(t, follower.URL, "k", "v", "c", 1)
	if code != http.StatusOK || !strings.Contains(body, `"duplicate":true`) {
		t.Fatalf("retry through the follower: got %d %s, want 200 marked duplicate", code, body)
	}
	write(t, leader.URL, "k", "v2", "c", 2)
	if code, body := write(t, follower.URL, "k", "v", "c", 1); code != http.StatusConflict {
		t.Fatalf("stale write through the follower: got %d %s, want 409", code, body)
	}
}

func TestRetryThroughAnotherNode(t *testing.T) {
	ids, url, stores := startCluster(t)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if code, _ := write(t, url(ids[0]), "x", "from alice", "alice", 1); code == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no write accepted after 5s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if code, body := write(t, url(ids[1]), "x", "from bob", "bob", 1); code != http.StatusOK {
		t.Fatalf("bob's write: %d %s", code, body)
	}
	// Alice retries through a third node, as a client does when the first
	// one stops answering.
	if code, body := write(t, url(ids[2]), "x", "from alice", "alice", 1); code != http.StatusOK || !strings.Contains(body, `"duplicate":true`) {
		t.Fatalf("alice's retry: got %d %s, want 200 marked duplicate", code, body)
	}
	if code, body := send(t, "GET", url(ids[2])+"/kv/x", ""); !strings.Contains(body, "from bob") {
		t.Fatalf("x after the retry: %d %s, want Bob's write to stand", code, body)
	}
	// Every node applied the retry the same way: Bob's value stays.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		done := true
		for _, id := range ids {
			v, _ := stores[id].Get("x")
			done = done && v == "from bob"
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("not every node has x = from bob after 5s")
		}
	}
}
