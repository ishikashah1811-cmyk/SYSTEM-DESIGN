// Command bench measures a raftkv cluster of three real server processes
// on this machine:
//
//   - how many writes and reads per second it serves, and how long each
//     one takes, with different numbers of clients sending requests at the
//     same time;
//   - how long it takes to recover when the leader is killed.
//
// Run it from the raftkv folder:
//
//	go run ./cmd/bench
//	go run ./cmd/bench -duration 10s -clients 1,8,64 -failovers 10
//
// The nodes keep their data in a temporary folder, which is removed at the
// end. All three share this machine's CPUs and disk, so the numbers say how
// the code performs, not how a cluster of separate machines would.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/client"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/app"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/config"
)

type options struct {
	duration  time.Duration
	clients   []int
	failovers int
	keys      int
	valueSize int
}

func main() {
	// The nodes are this same program, run again with nodeEnv set.
	if os.Getenv(nodeEnv) == "1" {
		cfg, err := config.Load()
		if err != nil {
			log.Fatal(err)
		}
		log.Fatal(app.Run(cfg))
	}

	var opts options
	var clients string
	flag.DurationVar(&opts.duration, "duration", 5*time.Second, "how long each throughput test runs")
	flag.StringVar(&clients, "clients", "1,4,16,64", "how many clients send requests at the same time, one test for each number")
	flag.IntVar(&opts.failovers, "failovers", 5, "how many times to kill the leader")
	flag.IntVar(&opts.keys, "keys", 10000, "how many different keys the requests use")
	flag.IntVar(&opts.valueSize, "value", 100, "size of each value written, in bytes")
	flag.Parse()
	for _, s := range strings.Split(clients, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 1 {
			log.Fatalf("-clients %q: want whole numbers from 1 up, separated by commas", clients)
		}
		opts.clients = append(opts.clients, n)
	}
	if opts.duration <= 0 || opts.failovers < 0 || opts.keys < 1 || opts.valueSize < 0 {
		log.Fatal("-duration, -keys must be positive; -failovers, -value must not be negative")
	}
	log.SetFlags(0)

	dir, err := os.MkdirTemp("", "raftkv-bench-")
	if err != nil {
		log.Fatal(err)
	}
	c, err := newCluster(dir)
	if err != nil {
		log.Fatal(err)
	}
	cleanup := func() {
		c.stopAll()
		os.RemoveAll(dir)
	}
	interrupted := make(chan os.Signal, 1)
	signal.Notify(interrupted, os.Interrupt)
	go func() {
		<-interrupted
		cleanup()
		os.Exit(1)
	}()

	err = run(c, opts)
	cleanup()
	if err != nil {
		log.Fatal(err)
	}
}

func run(c *cluster, opts options) error {
	fmt.Printf("raftkv benchmark: 3 nodes on this machine (%s, %d CPUs)\n", runtime.GOOS, runtime.NumCPU())
	fmt.Printf("%v per test, %d keys, %d-byte values\n", opts.duration, opts.keys, opts.valueSize)
	if d, err := fsyncTime(c.dir); err == nil {
		fmt.Printf("this disk takes %s to write and flush a small record (fsync); every write waits for at least two\n", ms(d))
	}
	fmt.Println()

	for _, id := range c.ids {
		if err := c.start(id); err != nil {
			return err
		}
	}
	leader, _, err := c.waitSettled()
	if err != nil {
		return err
	}

	value := strings.Repeat("x", opts.valueSize)
	key := func() string { return "key" + strconv.Itoa(rand.IntN(opts.keys)) }
	put := func(node string) func(int) func() error {
		return func(int) func() error {
			cl := client.New(c.order(node)...)
			return func() error { return cl.Put(context.Background(), key(), value) }
		}
	}
	get := func(node, query string) func(int) func() error {
		return func(int) func() error {
			return func() error { return c.get(node, key(), query) }
		}
	}

	// Every key gets a value first, so that every read finds one.
	start := time.Now()
	fmt.Printf("writing all %d keys once... ", opts.keys)
	var mu sync.Mutex
	var loadErr error
	var wg sync.WaitGroup
	for w := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := client.New(c.order(leader)...)
			for k := w; k < opts.keys; k += 32 {
				if err := cl.Put(context.Background(), "key"+strconv.Itoa(k), value); err != nil {
					mu.Lock()
					loadErr = err
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	if loadErr != nil {
		return fmt.Errorf("writing the keys: %w", loadErr)
	}
	fmt.Printf("done in %s\n\n", time.Since(start).Round(time.Millisecond))

	// Each test sends its requests to the leader or to a follower, chosen
	// again before each run in case the leader changed.
	tests := []struct {
		title string
		op    func(leader, follower string) func(int) func() error
	}{
		{"Writes sent to the leader",
			func(leader, _ string) func(int) func() error { return put(leader) }},
		{"Writes sent to a follower, which passes them on to the leader",
			func(_, follower string) func(int) func() error { return put(follower) }},
		{"Reads from the leader, up to date (it confirms it still leads first)",
			func(leader, _ string) func(int) func() error { return get(leader, "") }},
		{"Reads from a follower's own copy (?stale=true), may be slightly behind",
			func(_, follower string) func(int) func() error { return get(follower, "?stale=true") }},
	}
	for _, test := range tests {
		fmt.Println(test.title)
		fmt.Printf("  %7s %9s %9s %9s %9s %9s\n", "clients", "per sec", "p50", "p95", "p99", "max")
		for _, n := range opts.clients {
			leader, _, err := c.waitSettled()
			if err != nil {
				return err
			}
			follower := c.ids[0]
			if follower == leader {
				follower = c.ids[1]
			}
			r := load(n, opts.duration, test.op(leader, follower))
			fmt.Printf("  %7d %9s %9s %9s %9s %9s\n", n, thousands(r.perSecond()),
				ms(r.percentile(50)), ms(r.percentile(95)), ms(r.percentile(99)), ms(r.percentile(100)))
			if r.failed > 0 {
				fmt.Printf("          %d requests failed, the first with: %v\n", r.failed, r.firstErr)
			}
		}
		fmt.Println()
	}

	if opts.failovers == 0 {
		return nil
	}
	const writers = 4
	fmt.Printf("Killing the leader (SIGKILL) while %d clients write, %d times\n", writers, opts.failovers)
	fmt.Printf("  %5s %8s %10s %14s %15s %14s %7s\n", "round", "killed", "elections", "new leader in", "writes paused", "slowest write", "failed")
	var elected, paused []time.Duration
	for round := 1; round <= opts.failovers; round++ {
		f, err := failover(c, writers, key, value)
		if err != nil {
			return fmt.Errorf("failover %d: %w", round, err)
		}
		fmt.Printf("  %5d %8s %10d %14s %15s %14s %7d\n", round, f.killed, f.elections, ms(f.elected), ms(f.paused), ms(f.slowest), f.failed)
		elected = append(elected, f.elected)
		paused = append(paused, f.paused)
	}
	fmt.Printf("  new leader in:  median %s, min %s, max %s (from the kill)\n", ms(median(elected)), ms(slices.Min(elected)), ms(slices.Max(elected)))
	fmt.Printf("  writes paused:  median %s, min %s, max %s (the longest time with no write confirmed)\n", ms(median(paused)), ms(slices.Min(paused)), ms(slices.Max(paused)))
	fmt.Println("  More than one election: the first found no winner, such as when two nodes asked for votes at")
	fmt.Println("  the same moment, so they waited another election timeout. Clients wait a little longer each")
	fmt.Println("  time they retry, so writes resume a little after the new leader is in.")
	return nil
}

// result is what one throughput test measured.
type result struct {
	elapsed  time.Duration
	took     []time.Duration // how long each successful request took, sorted
	failed   int
	firstErr error
}

func (r result) perSecond() int {
	return int(float64(len(r.took)) / r.elapsed.Seconds())
}

// percentile returns the time within which p percent of the requests
// finished.
func (r result) percentile(p float64) time.Duration {
	if len(r.took) == 0 {
		return 0
	}
	i := int(float64(len(r.took))*p/100+0.5) - 1
	return r.took[min(max(i, 0), len(r.took)-1)]
}

// load runs n clients for d, each sending one request after another, and
// times every request. newClient(i) returns the function that sends one
// request for client i.
func load(n int, d time.Duration, newClient func(i int) func() error) result {
	send := make([]func() error, n)
	for i := range send {
		send[i] = newClient(i)
	}
	took := make([][]time.Duration, n)
	failed := make([]int, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := time.Now()
	deadline := start.Add(d)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				t := time.Now()
				if err := send[i](); err != nil {
					failed[i]++
					if errs[i] == nil {
						errs[i] = err
					}
					continue
				}
				took[i] = append(took[i], time.Since(t))
			}
		}()
	}
	wg.Wait()
	r := result{elapsed: time.Since(start), took: slices.Concat(took...)}
	slices.Sort(r.took)
	for i := range n {
		r.failed += failed[i]
		if r.firstErr == nil {
			r.firstErr = errs[i]
		}
	}
	return r
}

// failoverResult is what one leader kill measured.
type failoverResult struct {
	killed    string
	elections int           // how many terms the election took
	elected   time.Duration // from the kill until another node said it was the new leader
	paused    time.Duration // the longest time between two confirmed writes
	slowest   time.Duration // the longest any one write took
	failed    int           // writes no node confirmed within the client's 10s
}

// failover kills the leader while writers clients write, measures how long
// the cluster takes to recover, then starts the old leader again and waits
// for it to catch up.
func failover(c *cluster, writers int, key func() string, value string) (failoverResult, error) {
	leader, term, err := c.waitSettled()
	if err != nil {
		return failoverResult{}, err
	}
	type write struct {
		start, end time.Time
		err        error
	}
	var mu sync.Mutex
	var writes []write
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var once sync.Once
	stopWriters := func() {
		once.Do(func() {
			close(stop)
			wg.Wait()
		})
	}
	defer stopWriters()
	for range writers {
		cl := client.New(c.order(leader)...)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				start := time.Now()
				err := cl.Put(context.Background(), key(), value)
				mu.Lock()
				writes = append(writes, write{start, time.Now(), err})
				mu.Unlock()
			}
		}()
	}

	time.Sleep(500 * time.Millisecond)
	killed := time.Now()
	c.kill(leader)
	dead := time.Now() // the old leader can answer no request sent after this
	f := failoverResult{killed: leader}

	// Ask the other nodes who leads, about every millisecond.
	newLeader := ""
	for deadline := time.Now().Add(10 * time.Second); newLeader == ""; {
		for _, id := range c.running() {
			if s, err := c.status(id); err == nil && s.Role == "leader" && s.Term > term {
				newLeader, f.elections = id, s.Term-term
			}
		}
		f.elected = time.Since(killed)
		if time.Now().After(deadline) {
			return f, errors.New("no new leader 10s after the leader was killed")
		}
		time.Sleep(time.Millisecond)
	}

	// Wait until a write sent after the old leader died is confirmed: only
	// the new leader can have confirmed it. (One confirmed just after the
	// kill may have been answered by the old leader just before.)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		mu.Lock()
		resumed := slices.ContainsFunc(writes, func(w write) bool { return w.err == nil && w.start.After(dead) })
		mu.Unlock()
		if resumed {
			break
		}
		if time.Now().After(deadline) {
			return f, errors.New("no write confirmed 10s after the leader was killed")
		}
	}
	time.Sleep(300 * time.Millisecond)
	stopWriters()
	var confirmed []time.Time
	for _, w := range writes {
		f.slowest = max(f.slowest, w.end.Sub(w.start))
		if w.err != nil {
			f.failed++
		} else {
			confirmed = append(confirmed, w.end)
		}
	}
	slices.SortFunc(confirmed, time.Time.Compare)
	for i := 1; i < len(confirmed); i++ {
		f.paused = max(f.paused, confirmed[i].Sub(confirmed[i-1]))
	}

	if err := c.start(leader); err != nil {
		return f, err
	}
	return f, nil
}

// fsyncTime measures how long this disk takes to append a small record to
// a file and flush it, as the write-ahead log does for every entry.
func fsyncTime(dir string) (time.Duration, error) {
	f, err := os.Create(filepath.Join(dir, "fsync-test"))
	if err != nil {
		return 0, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	record := make([]byte, 128)
	const n = 200
	start := time.Now()
	for range n {
		if _, err := f.Write(record); err != nil {
			return 0, err
		}
		if err := f.Sync(); err != nil {
			return 0, err
		}
	}
	return time.Since(start) / n, nil
}

func median(ds []time.Duration) time.Duration {
	s := slices.Sorted(slices.Values(ds))
	return s[len(s)/2]
}

// ms formats d in milliseconds, with fewer decimals as it grows.
func ms(d time.Duration) string {
	m := float64(d) / float64(time.Millisecond)
	switch {
	case m < 10:
		return strconv.FormatFloat(m, 'f', 2, 64) + "ms"
	case m < 100:
		return strconv.FormatFloat(m, 'f', 1, 64) + "ms"
	}
	return strconv.FormatFloat(m, 'f', 0, 64) + "ms"
}

// thousands formats n with commas, as in 12,345.
func thousands(n int) string {
	s := strconv.Itoa(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// readAll reads and closes a response body.
func readAll(resp *http.Response) string {
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}
