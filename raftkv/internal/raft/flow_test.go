package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"
)

// proposeMany proposes count commands named after prefix on the leader,
// from clients goroutines at once, and fails the test if any is not
// committed.
func proposeMany(t *testing.T, leader *Node, prefix string, clients, count int) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make(chan error, count)
	for i := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := i; j < count; j += clients {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, err := leader.Propose(ctx, json.RawMessage(fmt.Sprintf(`"%s%d"`, prefix, j)))
				cancel()
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("propose: %v", err)
	}
}

func TestEntriesAreNotSentOverAndOver(t *testing.T) {
	// Each AppendEntries carries every entry the follower has not yet
	// confirmed. Sending one for each new entry while earlier ones are
	// still on their way would send the same entries many times over.
	c := newCluster(t, "n1", "n2", "n3")
	c.net.setFaults(&faults{maxDelay: 2 * time.Millisecond}) // so that messages overlap
	c.start()
	leader := c.node(waitForLeader(t, c.nodes(c.ids...)...).ID)

	const count = 1000
	before := c.net.entries.Load()
	proposeMany(t, leader, "x", 50, count)
	sent := c.net.entries.Load() - before
	t.Logf("%d entries proposed, %d sent to 2 followers", count, sent)
	// Each of the two followers needs each entry once. A few may be sent
	// again, such as when a heartbeat finds a follower behind.
	if limit := int64(2 * count * 3 / 2); sent > limit {
		t.Fatalf("%d entries proposed, %d sent to 2 followers: want at most %d", count, sent, limit)
	}
}

func TestQuietOnceCaughtUp(t *testing.T) {
	// A follower catches up from a snapshot while writes go on. Once it
	// has, and the writes stop, the leader sends only heartbeats.
	c := newSnapshottingCluster(t, 20, "n1", "n2", "n3")
	c.net.setFaults(&faults{maxDelay: 2 * time.Millisecond})
	c.start()
	leader := waitForLeader(t, c.nodes(c.ids...)...)
	behind := except(c.ids, leader.ID)[0]
	c.crash(behind)
	proposeMany(t, c.node(leader.ID), "a", 10, 200)

	done := make(chan struct{})
	go func() {
		defer close(done)
		proposeMany(t, c.node(leader.ID), "b", 10, 200)
	}()
	c.restart(behind)
	<-done
	want := c.app(leader.ID).list()
	c.waitApplied(t, want, c.ids...)
	if c.app(behind).restored() == 0 {
		t.Fatalf("%s caught up without installing a snapshot", behind)
	}

	time.Sleep(50 * time.Millisecond) // the last answers arrive
	before := c.net.appends.Load()
	const quiet = 300 * time.Millisecond
	time.Sleep(quiet)
	// A heartbeat to each follower every 10ms: about 60.
	if sent := c.net.appends.Load() - before; sent > 120 {
		t.Fatalf("%d AppendEntries in %v with nothing new to send: want only heartbeats, about 60", sent, quiet)
	}
}

func TestReadsShareRounds(t *testing.T) {
	// Each read needs a majority to answer a round of AppendEntries that
	// began after it. Reads that arrive while a round is on its way share
	// the next one.
	c := newCluster(t, "n1", "n2", "n3")
	c.net.setFaults(&faults{maxDelay: 5 * time.Millisecond})
	c.start()
	c.propose(t, c.ids, `"a"`)
	leader := c.node(waitForLeader(t, c.nodes(c.ids...)...).ID)

	const reads = 100
	before := c.net.appends.Load()
	var wg sync.WaitGroup
	errs := make(chan error, reads)
	for range reads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			errs <- leader.ReadIndex(ctx)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("read: %v", err)
		}
	}
	// One round per read would be 200 messages.
	sent := c.net.appends.Load() - before
	t.Logf("%d reads sent %d AppendEntries", reads, sent)
	if sent > reads/2 {
		t.Fatalf("%d reads sent %d AppendEntries: want rounds shared, at most %d", reads, sent, reads/2)
	}
}
