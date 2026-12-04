package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/client"
)

// The crash test starts real server processes by running this test binary
// again with nodeEnv set: then it runs main instead of the tests.
const nodeEnv = "RAFTKV_CRASH_TEST_NODE"

func TestMain(m *testing.M) {
	if os.Getenv(nodeEnv) == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

// TestCrashes runs a cluster of three real server processes. While clients
// write and read over HTTP, it kills nodes with SIGKILL (no chance to clean
// up, as in a power cut or a crash), restarts them, cuts the network between
// them, and lets requests reach a node while its answers are lost. The
// nodes talk to each other through proxies that the test controls; clients
// talk to the nodes directly.
//
// At the end it brings every node back, waits for the cluster to recover,
// and checks that:
//
//   - every write that was confirmed (200 OK) is on every node;
//   - every write whose outcome the client never learned is on every node
//     or on none (the writers retry each write on other nodes for up to 3
//     seconds, so there are few of these);
//   - every read that returned 200 OK saw every write confirmed before it
//     began;
//   - no two nodes became leader of the same term;
//   - no node crashed on its own, panicked or had a data race.
//
// It runs for 5 seconds; set CHAOS_TIME, e.g. CHAOS_TIME=1m, to run longer:
//
//	CHAOS_TIME=1m go test ./cmd/server -run Crashes -v
func TestCrashes(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real server processes")
	}
	duration := 5 * time.Second
	if v := os.Getenv("CHAOS_TIME"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatalf("CHAOS_TIME=%q: %v", v, err)
		}
		duration = d
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	ids := []string{"node1", "node2", "node3"}

	// Each node listens on its own port. Every message from one node to
	// another goes through the link between them.
	nodeURL := map[string]string{}
	for _, id := range ids {
		nodeURL[id] = "http://" + freeAddr(t)
	}
	links := map[[2]string]*link{}
	for _, from := range ids {
		for _, to := range ids {
			if from != to {
				links[[2]string{from, to}] = newLink(t, nodeURL[to])
			}
		}
	}
	setLinks := func(state linkState, pairs ...[2]string) {
		for _, pair := range pairs {
			links[pair].set(state)
		}
	}
	allLinks := func() [][2]string {
		var pairs [][2]string
		for pair := range links {
			pairs = append(pairs, pair)
		}
		return pairs
	}

	nodes := map[string]*process{}
	for _, id := range ids {
		var peers []string
		for _, other := range ids {
			if other != id {
				peers = append(peers, other+"="+links[[2]string{id, other}].url)
			}
		}
		u, _ := url.Parse(nodeURL[id])
		nodes[id] = &process{
			id:      id,
			exe:     exe,
			logPath: filepath.Join(dir, id+".log"),
			env: append(os.Environ(),
				nodeEnv+"=1",
				"NODE_ID="+id,
				"HOST="+u.Hostname(),
				"PORT="+u.Port(),
				"PEERS="+strings.Join(peers, ","),
				"DATA_DIR="+filepath.Join(dir, id),
				"HEARTBEAT_INTERVAL=20ms",
				"ELECTION_TIMEOUT_MIN=100ms",
				"ELECTION_TIMEOUT_MAX=200ms",
				"SNAPSHOT_THRESHOLD=50",
			),
		}
	}
	t.Cleanup(func() {
		for _, p := range nodes {
			p.kill()
		}
		if t.Failed() {
			for _, id := range ids {
				t.Logf("last lines of %s's log:\n%s", id, tail(nodes[id].logPath, 40))
			}
		}
	})
	for _, p := range nodes {
		p.start(t)
	}

	var (
		stop    = make(chan struct{})
		wg      sync.WaitGroup
		stats   crashStats
		hc      = &http.Client{Timeout: 2 * time.Second}
		ackMu   sync.Mutex
		acked   []string              // confirmed keys, in the order they were confirmed
		values  = map[string]string{} // key -> value, for every key ever written
		unknown []string              // keys whose writes may or may not have been saved
		errMu   sync.Mutex
		errs    []string
	)
	stopped := func() bool {
		select {
		case <-stop:
			return true
		default:
			return false
		}
	}
	report := func(format string, args ...any) {
		errMu.Lock()
		defer errMu.Unlock()
		if len(errs) < 20 {
			errs = append(errs, fmt.Sprintf(format, args...))
		}
	}

	// Writers: each writes keys no other writer uses, and never writes the
	// same key twice. Each is a client.Client, which retries a write on the
	// other nodes until one confirms it, for up to 3 seconds. Each starts
	// with a different node, so some writes go through a follower.
	var writers []*client.Client
	for w := 1; w <= 3; w++ {
		var urls []string
		for i := range ids {
			urls = append(urls, nodeURL[ids[(w+i)%len(ids)]])
		}
		c := client.New(urls...)
		c.AttemptTimeout = time.Second
		writers = append(writers, c)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seq := 1; !stopped(); seq++ {
				key, value := fmt.Sprintf("w%d-%d", w, seq), fmt.Sprintf("v%d-%d", w, seq)
				ackMu.Lock()
				values[key] = value
				ackMu.Unlock()
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				err := c.Put(ctx, key, value)
				cancel()
				ackMu.Lock()
				if err == nil {
					acked = append(acked, key)
					stats.confirmed.Add(1)
				} else {
					unknown = append(unknown, key)
					stats.unconfirmed.Add(1)
					if !errors.Is(err, client.ErrUnconfirmed) {
						report("write of %s refused: %v", key, err)
					}
				}
				ackMu.Unlock()
			}
		}()
	}

	// Readers: an up-to-date read that answers must see every write that
	// was confirmed before it began.
	for r := 1; r <= 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stopped() {
				ackMu.Lock()
				if len(acked) == 0 {
					ackMu.Unlock()
					time.Sleep(10 * time.Millisecond)
					continue
				}
				key := acked[rand.IntN(len(acked))]
				want := values[key]
				ackMu.Unlock()
				node := ids[rand.IntN(len(ids))]
				status, body := do(hc, http.MethodGet, nodeURL[node]+"/kv/"+key, "")
				stats.reads.Add(1)
				switch status {
				case http.StatusOK:
					stats.confirmedReads.Add(1)
					if got := valueOf(body); got != want {
						report("read of %s from %s returned %q, want %q", key, node, got, want)
					}
				case http.StatusNotFound:
					report("read of %s from %s said not found, but the write was confirmed before the read began", key, node)
				default:
					time.Sleep(10 * time.Millisecond) // no leader, or this node is down or cut off
				}
			}
		}()
	}

	// Faults, one every 100 to 600ms.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stopped() {
			time.Sleep(time.Duration(100+rand.IntN(500)) * time.Millisecond)
			id := ids[rand.IntN(len(ids))]
			switch rand.IntN(10) {
			case 0, 1, 2:
				if nodes[id].kill() {
					stats.kills.Add(1)
				}
			case 3, 4, 5:
				for _, p := range nodes {
					if !p.running() {
						p.start(t)
						stats.restarts.Add(1)
						break
					}
				}
			case 6:
				// Cut one node off from the other two, both ways.
				var pairs [][2]string
				for _, other := range ids {
					if other != id {
						pairs = append(pairs, [2]string{id, other}, [2]string{other, id})
					}
				}
				setLinks(down, pairs...)
				stats.partitions.Add(1)
			case 7:
				other := ids[rand.IntN(len(ids))]
				if other != id {
					setLinks(down, [2]string{id, other}) // one way only
					stats.linkCuts.Add(1)
				}
			case 8:
				other := ids[rand.IntN(len(ids))]
				if other != id {
					setLinks(lostReplies, [2]string{id, other})
					stats.lostReplies.Add(1)
				}
			case 9:
				setLinks(up, allLinks()...)
				stats.heals.Add(1)
			}
		}
	}()

	time.Sleep(duration)
	close(stop)
	wg.Wait()

	// Bring every node back on a healthy network. A write that goes
	// through now commits everything before it, so then every node must
	// catch up to the same state.
	setLinks(up, allLinks()...)
	for _, p := range nodes {
		if !p.running() {
			p.start(t)
			stats.restarts.Add(1)
		}
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		status, _ := do(hc, http.MethodPut, nodeURL[ids[0]]+"/kv/final", `{"value":"done"}`)
		if status == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no write went through within 20s of the faults ending (last status %d)", status)
		}
		for _, p := range nodes {
			if !p.running() {
				p.start(t) // it may have failed to start, e.g. while its port was not free yet
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	waitInSync(t, hc, nodeURL, ids)

	// Every confirmed write is on every node, and every other write is on
	// every node or on none. Each node answers from its own copy here.
	check := func(key string, mustExist bool) {
		var on []string
		for _, id := range ids {
			status, body := do(hc, http.MethodGet, nodeURL[id]+"/kv/"+key+"?stale=true", "")
			switch {
			case status == http.StatusOK && valueOf(body) == values[key]:
				on = append(on, id)
			case status == http.StatusOK:
				report("%s holds %s=%q, but %q was written", id, key, valueOf(body), values[key])
			case status != http.StatusNotFound:
				report("reading %s from %s at the end: status %d", key, id, status)
			}
		}
		switch {
		case mustExist && len(on) < len(ids):
			report("%s was confirmed, but only %v have it", key, on)
		case len(on) != 0 && len(on) != len(ids):
			report("%s is on %v but not on the others", key, on)
		case len(on) > 0 && !mustExist:
			stats.savedAnyway.Add(1)
		}
	}
	for _, key := range acked {
		check(key, true)
	}
	for _, key := range unknown {
		check(key, false)
	}

	// The nodes' own logs: one leader per term, and nothing went wrong
	// inside a node.
	for _, p := range nodes {
		p.kill()
	}
	leaders := map[int]string{}
	for _, id := range ids {
		data, err := os.ReadFile(nodes[id].logPath)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			if m := becameLeader.FindStringSubmatch(line); m != nil {
				term, _ := strconv.Atoi(m[1])
				if other, ok := leaders[term]; ok && other != id {
					report("two leaders in term %d: %s and %s", term, other, id)
				}
				leaders[term] = id
			}
			for _, bad := range []string{"DATA RACE", "panic:", "cannot save"} {
				if strings.Contains(line, bad) {
					report("%s logged: %s", id, line)
				}
			}
			switch {
			case strings.Contains(line, "took a snapshot"):
				stats.snapshots.Add(1)
			case strings.Contains(line, "installed a snapshot from"):
				stats.installed.Add(1)
			}
		}
	}
	for _, p := range nodes {
		for _, exit := range p.exits() {
			report("%s exited on its own: %s", p.id, exit)
		}
	}

	if len(errs) > 0 {
		t.Fatalf("%d problems:\n%s", len(errs), strings.Join(errs, "\n"))
	}
	maxTerm := 0
	for term := range leaders {
		maxTerm = max(maxTerm, term)
	}
	var retries, duplicates int64
	for _, c := range writers {
		retries += c.Stats().Retries
		duplicates += c.Stats().Duplicates
	}
	t.Logf("%d writes confirmed, %d not confirmed (of which %d were saved anyway); %d of %d reads answered",
		stats.confirmed.Load(), stats.unconfirmed.Load(), stats.savedAnyway.Load(), stats.confirmedReads.Load(), stats.reads.Load())
	t.Logf("writers retried %d times; %d retries found the write already saved, and were not applied again",
		retries, duplicates)
	t.Logf("%d kills, %d restarts, %d partitions, %d one-way cuts, %d links losing replies, %d heals",
		stats.kills.Load(), stats.restarts.Load(), stats.partitions.Load(), stats.linkCuts.Load(), stats.lostReplies.Load(), stats.heals.Load())
	t.Logf("%d leaders elected, up to term %d; %d snapshots taken, %d installed by a follower",
		len(leaders), maxTerm, stats.snapshots.Load(), stats.installed.Load())
}

type crashStats struct {
	confirmed, unconfirmed, savedAnyway   atomic.Int64
	reads, confirmedReads                 atomic.Int64
	kills, restarts, partitions, linkCuts atomic.Int64
	lostReplies, heals                    atomic.Int64
	snapshots, installed                  atomic.Int64
}

var becameLeader = regexp.MustCompile(`term (\d+), became leader`)

// waitInSync waits until every node agrees on the leader and has committed
// everything in the leader's log.
func waitInSync(t *testing.T, hc *http.Client, nodeURL map[string]string, ids []string) {
	t.Helper()
	type status struct {
		Role                   string
		Term                   int
		Leader                 string
		LastIndex, CommitIndex int
	}
	var last []status
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		last = last[:0]
		for _, id := range ids {
			code, body := do(hc, http.MethodGet, nodeURL[id]+"/raft/status", "")
			var s status
			if code != http.StatusOK || json.Unmarshal([]byte(body), &s) != nil {
				break
			}
			last = append(last, s)
		}
		if len(last) == len(ids) && slices.IndexFunc(last, func(s status) bool {
			return s.Term != last[0].Term || s.Leader != last[0].Leader || s.Leader == "" ||
				s.CommitIndex != last[0].CommitIndex || s.CommitIndex != s.LastIndex
		}) < 0 {
			return
		}
	}
	t.Fatalf("the nodes did not get back in sync within 20s: %+v", last)
}

// do sends one request and returns the status, or 0 if there was no answer.
func do(hc *http.Client, method, url, body string) (int, string) {
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		return 0, ""
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, ""
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(data)
}

func valueOf(body string) string {
	var v struct{ Value string }
	json.Unmarshal([]byte(body), &v)
	return v.Value
}

// freeAddr returns a local address that nothing is listening on.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func tail(path string, n int) string {
	data, _ := os.ReadFile(path)
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}

// process is one server process, which can be killed and started again.
type process struct {
	id, exe, logPath string
	env              []string

	mu        sync.Mutex
	cmd       *exec.Cmd
	done      chan struct{} // closed when the process has exited
	killing   bool
	selfExits []string // how the process ended, each time it exited without being killed
}

func (p *process) start(t *testing.T) {
	p.mu.Lock()
	defer p.mu.Unlock()
	logFile, err := os.OpenFile(p.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(p.exe)
	cmd.Env = p.env
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		logFile.Close()
		t.Fatalf("starting %s: %v", p.id, err)
	}
	p.cmd, p.done, p.killing = cmd, make(chan struct{}), false
	done := p.done
	go func() {
		err := cmd.Wait()
		logFile.Close()
		p.mu.Lock()
		if !p.killing {
			last := lastLine(p.logPath)
			// A port can stay taken for a moment after a process dies; the
			// test starts the node again later.
			if !strings.Contains(last, "listen tcp") {
				p.selfExits = append(p.selfExits, fmt.Sprintf("%v, last log line: %s", err, last))
			}
		}
		p.mu.Unlock()
		close(done)
	}()
}

// kill stops the process at once, with no chance to clean up, and reports
// whether it was running.
func (p *process) kill() bool {
	p.mu.Lock()
	if p.cmd == nil || !p.isRunning() {
		p.mu.Unlock()
		return false
	}
	p.killing = true
	p.cmd.Process.Kill()
	done := p.done
	p.mu.Unlock()
	<-done
	return true
}

func (p *process) running() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cmd != nil && p.isRunning()
}

func (p *process) isRunning() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

func (p *process) exits() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.selfExits)
}

func lastLine(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	var last string
	for s := bufio.NewScanner(f); s.Scan(); {
		if line := strings.TrimSpace(s.Text()); line != "" {
			last = line
		}
	}
	return last
}

// link carries the messages from one node to another. It can be cut, in
// which case messages vanish: the sender waits until it gives up, as with
// a real network failure. Or it can lose only the replies: the target gets
// and acts on each message, but the sender never hears back.
type link struct {
	url   string
	proxy *httputil.ReverseProxy
	state atomic.Int32
	quit  chan struct{}
}

type linkState int32

const (
	up linkState = iota
	down
	lostReplies
)

func newLink(t *testing.T, target string) *link {
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	l := &link{proxy: httputil.NewSingleHostReverseProxy(u), quit: make(chan struct{})}
	l.proxy.ErrorLog = log.New(io.Discard, "", 0) // a node that is down is expected
	srv := httptest.NewServer(l)
	l.url = srv.URL
	t.Cleanup(func() {
		close(l.quit)
		srv.CloseClientConnections()
		srv.Close()
	})
	return l
}

func (l *link) set(s linkState) { l.state.Store(int32(s)) }

func (l *link) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch linkState(l.state.Load()) {
	case down:
	case lostReplies:
		l.proxy.ServeHTTP(httptest.NewRecorder(), r.Clone(context.WithoutCancel(r.Context())))
	default:
		l.proxy.ServeHTTP(w, r)
		return
	}
	select { // the message, or its reply, is lost: the sender times out
	case <-r.Context().Done():
	case <-l.quit:
	}
}
