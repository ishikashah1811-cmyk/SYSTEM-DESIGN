package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestRandomFaults runs a cluster through random crashes, restarts, network
// partitions, one-way link cuts and a flaky network that loses, delays,
// reorders and duplicates messages, while clients keep writing and reading.
// Along the way and at the end it checks what Raft promises:
//
//   - at most one leader per term;
//   - every node applies the same commands in the same order (a node may be
//     behind, but never different);
//   - a write that was confirmed is never lost, and it ends up exactly where
//     Propose said;
//   - no command is applied twice;
//   - a read confirmed by ReadIndex sees every write confirmed before it.
//
// It runs for 2 seconds per cluster size. To run it for longer, or to repeat
// a run's schedule of faults, set CHAOS_TIME and CHAOS_SEED:
//
//	CHAOS_TIME=1m go test ./internal/raft -run RandomFaults -v
func TestRandomFaults(t *testing.T) {
	duration := 2 * time.Second
	if v := os.Getenv("CHAOS_TIME"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatalf("CHAOS_TIME=%q: %v", v, err)
		}
		duration = d
	}
	if testing.Short() {
		duration = 500 * time.Millisecond
	}
	seed := uint64(time.Now().UnixNano())
	if v := os.Getenv("CHAOS_SEED"); v != "" {
		s, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatalf("CHAOS_SEED=%q: %v", v, err)
		}
		seed = s
	}
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d nodes", size), func(t *testing.T) {
			runChaos(t, size, duration, seed)
		})
	}
}

// chaosStats counts what happened during a run.
type chaosStats struct {
	proposed, confirmed, failed   atomic.Int64
	reads, confirmedReads         atomic.Int64
	crashes, restarts, partitions atomic.Int64
	linkCuts, heals, flakyPeriods atomic.Int64
}

func runChaos(t *testing.T, size int, duration time.Duration, seed uint64) {
	logs := watchLogs(t)
	t.Logf("CHAOS_SEED=%d repeats this schedule of faults", seed)
	seed += uint64(size) // a different schedule for each cluster size

	var ids []string
	for i := 1; i <= size; i++ {
		ids = append(ids, fmt.Sprintf("n%d", i))
	}
	h := &history{}
	c := startCluster(t, &cluster{ids: ids, snapshotThreshold: 10, history: h})
	c.start()

	var (
		stats chaosStats
		stop  = make(chan struct{})
		wg    sync.WaitGroup

		ackMu     sync.Mutex
		acked     []string           // confirmed commands, in the order they were confirmed
		positions = map[string]int{} // confirmed command -> position Propose returned
		proposed  sync.Map           // every command ever proposed
	)
	stopped := func() bool {
		select {
		case <-stop:
			return true
		default:
			return false
		}
	}

	// leader returns a running node that believes it is leader, with its
	// state machine, or nil if there is none right now.
	leader := func(rng *rand.Rand) (*Node, *recorder) {
		for _, i := range rng.Perm(len(ids)) {
			if n, app := c.member(ids[i]); n != nil && n.Status().Role == Leader {
				return n, app
			}
		}
		return nil, nil
	}

	// Clients: each proposes commands no other client uses, one at a time,
	// to whichever node says it is leader. A command that fails may still
	// have been committed, so it is never sent again.
	for client := 1; client <= 3; client++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(client)))
			for seq := 1; !stopped(); seq++ {
				n, _ := leader(rng)
				if n == nil {
					time.Sleep(time.Millisecond)
					seq--
					continue
				}
				cmd := fmt.Sprintf(`"c%d-%d"`, client, seq)
				proposed.Store(cmd, true)
				stats.proposed.Add(1)
				ctx, cancel := context.WithTimeout(context.Background(), 2*testTiming.ElectionTimeoutMax)
				v, err := n.Propose(ctx, json.RawMessage(cmd))
				cancel()
				if err != nil {
					stats.failed.Add(1)
					continue
				}
				stats.confirmed.Add(1)
				ackMu.Lock()
				acked = append(acked, cmd)
				positions[cmd] = v.(int)
				ackMu.Unlock()
			}
		}()
	}

	// Readers: a read confirmed by ReadIndex must see every write that was
	// confirmed before the read began.
	var readErrMu sync.Mutex
	var readErrs []string
	for reader := 1; reader <= 2; reader++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(100+reader)))
			for !stopped() {
				n, app := leader(rng)
				if n == nil {
					time.Sleep(time.Millisecond)
					continue
				}
				ackMu.Lock()
				before := slices.Clone(acked)
				ackMu.Unlock()
				stats.reads.Add(1)
				ctx, cancel := context.WithTimeout(context.Background(), 2*testTiming.ElectionTimeoutMax)
				err := n.ReadIndex(ctx)
				cancel()
				if err != nil {
					continue
				}
				stats.confirmedReads.Add(1)
				seen := map[string]bool{}
				for _, cmd := range app.list() {
					seen[cmd] = true
				}
				for _, cmd := range before {
					if !seen[cmd] {
						readErrMu.Lock()
						readErrs = append(readErrs, fmt.Sprintf("a read on %s confirmed by ReadIndex missed %s, confirmed before the read began", n.cfg.ID, cmd))
						readErrMu.Unlock()
						break
					}
				}
				time.Sleep(time.Millisecond)
			}
		}()
	}

	// Faults, one every 50 to 300ms. Any number of nodes can be down or cut
	// off at once: then nothing commits, but nothing must go wrong either.
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewPCG(seed, 0))
		up := map[string]bool{}
		for _, id := range ids {
			up[id] = true
		}
		pick := func(want bool) (string, bool) {
			var some []string
			for _, id := range ids {
				if up[id] == want {
					some = append(some, id)
				}
			}
			if len(some) == 0 {
				return "", false
			}
			return some[rng.IntN(len(some))], true
		}
		for !stopped() {
			time.Sleep(testTiming.ElectionTimeoutMin + time.Duration(rng.Int64N(int64(5*testTiming.ElectionTimeoutMin))))
			switch rng.IntN(7) {
			case 0, 1:
				if id, ok := pick(true); ok {
					c.crash(id)
					up[id] = false
					stats.crashes.Add(1)
				}
			case 2, 3:
				if id, ok := pick(false); ok {
					c.restart(id)
					up[id] = true
					stats.restarts.Add(1)
				}
			case 4:
				var group []string
				for _, i := range rng.Perm(size)[:1+rng.IntN(size-1)] {
					group = append(group, ids[i])
				}
				c.net.partition(group...)
				stats.partitions.Add(1)
			case 5:
				from, to := ids[rng.IntN(size)], ids[rng.IntN(size)]
				if from != to {
					c.net.cutLink(from, to)
					stats.linkCuts.Add(1)
				}
			case 6:
				c.net.heal()
				stats.heals.Add(1)
				if rng.IntN(2) == 0 {
					c.net.setFaults(&faults{dropRequest: 0.1, dropReply: 0.1, duplicate: 0.1, maxDelay: 2 * testTiming.HeartbeatInterval})
					stats.flakyPeriods.Add(1)
				} else {
					c.net.setFaults(nil)
				}
			}
		}
		// Bring everything back for the final checks.
		c.net.heal()
		c.net.setFaults(nil)
		for _, id := range ids {
			if !up[id] {
				c.restart(id)
				stats.restarts.Add(1)
			}
		}
	}()

	time.Sleep(duration)
	close(stop)
	wg.Wait()

	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf(format, args...)
	}

	// With every node up and connected, the cluster must recover: elect a
	// leader and bring every node to the same state.
	c.propose(t, ids, `"final"`)
	var final []string
	deadline := time.Now().Add(10 * time.Second)
	for {
		final = c.app(ids[0]).list()
		same := len(final) > 0 && final[len(final)-1] == `"final"`
		for _, id := range ids[1:] {
			same = same && slices.Equal(c.app(id).list(), final)
		}
		if same {
			break
		}
		if time.Now().After(deadline) {
			for _, id := range ids {
				t.Logf("%s: %+v, applied %d commands", id, c.node(id).Status(), len(c.app(id).list()))
			}
			fail("the nodes did not all apply the same commands within 10s of the faults ending")
		}
		time.Sleep(5 * time.Millisecond)
	}

	if errs := h.errors(); len(errs) > 0 {
		fail("nodes applied different commands:\n%s", strings.Join(errs, "\n"))
	}
	if errs := logs.errors(); len(errs) > 0 {
		fail("%s", strings.Join(errs, "\n"))
	}
	if len(readErrs) > 0 {
		fail("stale reads:\n%s", strings.Join(readErrs, "\n"))
	}
	at := map[string]int{}
	for i, cmd := range final {
		if prev, ok := at[cmd]; ok {
			fail("%s was applied twice, at positions %d and %d", cmd, prev+1, i+1)
		}
		at[cmd] = i
		if _, ok := proposed.Load(cmd); !ok && cmd != `"final"` {
			fail("%s was applied, but no client proposed it", cmd)
		}
	}
	for _, cmd := range acked {
		i, ok := at[cmd]
		if !ok {
			fail("%s was confirmed, then lost", cmd)
		}
		if i+1 != positions[cmd] {
			fail("Propose said %s was applied at position %d, but it is at %d", cmd, positions[cmd], i+1)
		}
	}

	leaders, maxTerm := logs.elections()
	t.Logf("%d proposed, %d confirmed, %d failed (of which %d were committed anyway); %d of %d reads confirmed",
		stats.proposed.Load(), stats.confirmed.Load(), stats.failed.Load(),
		len(final)-1-int(stats.confirmed.Load()), stats.confirmedReads.Load(), stats.reads.Load())
	t.Logf("%d crashes, %d restarts, %d partitions, %d one-way link cuts, %d heals, %d flaky periods; %d leaders elected, up to term %d",
		stats.crashes.Load(), stats.restarts.Load(), stats.partitions.Load(), stats.linkCuts.Load(),
		stats.heals.Load(), stats.flakyPeriods.Load(), leaders, maxTerm)
}

// history is the one order of commands that every node must apply. The
// first node to apply a position decides what is there; every other node
// must apply the same command at that position.
type history struct {
	mu       sync.Mutex
	commands []string
	errs     []string
}

// check records that a node's state machine holds cmds at positions from
// from on (counted from 0), and that they agree with every other node.
func (h *history) check(cmds []string, from int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, cmd := range cmds {
		pos := from + i
		switch {
		case pos < len(h.commands) && h.commands[pos] != cmd:
			if len(h.errs) < 10 {
				h.errs = append(h.errs, fmt.Sprintf("position %d: applied %s, but another node applied %s", pos+1, cmd, h.commands[pos]))
			}
		case pos == len(h.commands):
			h.commands = append(h.commands, cmd)
		case pos > len(h.commands):
			h.errs = append(h.errs, fmt.Sprintf("position %d applied before position %d", pos+1, len(h.commands)+1))
		}
	}
}

func (h *history) errors() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.errs)
}

// logWatcher takes the nodes' log output during a test. It keeps the last
// lines, which it shows if the test fails, and checks that no two nodes
// ever became leader of the same term.
type logWatcher struct {
	mu      sync.Mutex
	lines   []string
	leaders map[int]string // term -> the node that became leader in it
	errs    []string
}

var becameLeader = regexp.MustCompile(`^.*?(\S+): term (\d+), became leader`)

func watchLogs(t *testing.T) *logWatcher {
	w := &logWatcher{leaders: map[int]string{}}
	flags := log.Flags()
	log.SetFlags(log.Lmicroseconds)
	log.SetOutput(w)
	t.Cleanup(func() {
		log.SetOutput(os.Stderr)
		log.SetFlags(flags)
		if t.Failed() {
			w.dump(t)
		}
	})
	return w
}

func (w *logWatcher) Write(p []byte) (int, error) {
	line := strings.TrimRight(string(p), "\n")
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.lines = append(w.lines, line); len(w.lines) > 400 {
		w.lines = w.lines[len(w.lines)-300:]
	}
	if m := becameLeader.FindStringSubmatch(line); m != nil {
		id, term := m[1], atoi(m[2])
		if other, ok := w.leaders[term]; ok && other != id {
			w.errs = append(w.errs, fmt.Sprintf("two leaders in term %d: %s and %s", term, other, id))
		}
		w.leaders[term] = id
	}
	return len(p), nil
}

func atoi(s string) int {
	n, _ := strconv.Atoi(s)
	return n
}

func (w *logWatcher) errors() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.errs)
}

// elections returns how many leaders were elected, and the latest term.
func (w *logWatcher) elections() (count, maxTerm int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for term := range w.leaders {
		maxTerm = max(maxTerm, term)
	}
	return len(w.leaders), maxTerm
}

// dump shows the last log lines in the test output.
func (w *logWatcher) dump(t *testing.T) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	t.Logf("last %d log lines:\n%s", len(w.lines), strings.Join(w.lines, "\n"))
}
