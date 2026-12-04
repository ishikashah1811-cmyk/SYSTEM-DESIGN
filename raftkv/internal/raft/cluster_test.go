package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testTiming is fast, but keeps the same proportions as the defaults.
var testTiming = Config{
	HeartbeatInterval:  10 * time.Millisecond,
	ElectionTimeoutMin: 50 * time.Millisecond,
	ElectionTimeoutMax: 100 * time.Millisecond,
}

// memStorage keeps a node's State in memory. It outlives the node, so a
// crashed node can be restarted from it, as from a file.
type memStorage struct {
	mu    sync.Mutex
	state State
}

func (m *memStorage) SaveTermAndVote(term int, votedFor string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.Term, m.state.VotedFor = term, votedFor
	return nil
}

func (m *memStorage) SaveEntries(from int, entries []LogEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	first := m.state.Snapshot.Index + 1
	if from < first || from > first+len(m.state.Log) {
		return fmt.Errorf("entry %d does not follow the log, which ends at %d", from, first+len(m.state.Log)-1)
	}
	m.state.Log = append(m.state.Log[:from-first], entries...)
	return nil
}

func (m *memStorage) SaveAll(st State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = st
	m.state.Log = slices.Clone(st.Log)
	return nil
}

func (m *memStorage) saved() State {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.state
	s.Log = slices.Clone(s.Log)
	return s
}

// recorder is a state machine for tests: it keeps every command applied to
// it, in order. Each value Propose gets back is the command's position. Its
// snapshot is the whole list, so a restored recorder still knows every
// command applied before the snapshot.
type recorder struct {
	mu       sync.Mutex
	applied  []string
	restores int      // how many snapshots it was restored from
	history  *history // if set, every command applied is checked against it
}

func (r *recorder) Apply(command json.RawMessage) any {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.applied = append(r.applied, string(command))
	if r.history != nil {
		r.history.check(r.applied[len(r.applied)-1:], len(r.applied)-1)
	}
	return len(r.applied)
}

func (r *recorder) Snapshot() (json.RawMessage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return json.Marshal(r.applied)
}

func (r *recorder) Restore(data json.RawMessage) error {
	var applied []string
	if err := json.Unmarshal(data, &applied); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.history != nil {
		r.history.check(applied, 0)
	}
	r.applied = applied
	r.restores++
	return nil
}

func (r *recorder) restored() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.restores
}

func (r *recorder) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.applied)
}

// network delivers RPCs between nodes in one process by calling the target
// node directly. Links can be cut, and a crashed node is taken off it. With
// faults set, it also loses, delays and duplicates messages, as a real
// network can.
type network struct {
	mu      sync.Mutex
	members map[string]*member
	cut     map[[2]string]bool // {from, to} pairs that drop every message
	faults  *faults            // nil: every message arrives at once, exactly once
	late    sync.WaitGroup     // duplicate messages still on their way

	// Counts of the AppendEntries sent, and of the entries in them.
	appends, entries atomic.Int64
}

// member is a running node on the network, with its state machine.
type member struct {
	node *Node
	app  *recorder

	// Held for reading while a message is handled, and for writing by a
	// crash, which waits for those messages and then marks the node down:
	// a crashed node must not change its saved state any more.
	mu   sync.RWMutex
	down bool
}

// faults says how often the network misbehaves. Each message is lost on the
// way there with probability dropRequest, has its answer lost with
// probability dropReply (the target has acted on it, but the sender never
// hears), and is delivered again later with probability duplicate. Every
// message is delayed by up to maxDelay, so messages also arrive out of order.
//
// As on a real network, a lost message or answer is not reported: the
// sender waits until it gives up. The same goes for a cut link. Only a
// message to a crashed node fails at once, as a connection to a process
// that is not running is refused.
type faults struct {
	dropRequest, dropReply, duplicate float64
	maxDelay                          time.Duration
}

var (
	errUnreachable = errors.New("unreachable")
	errCut         = errors.New("link cut")
)

// partition cuts every link between a node in group and a node outside it.
func (n *network) partition(group ...string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	in := map[string]bool{}
	for _, id := range group {
		in[id] = true
	}
	for a := range n.members {
		for b := range n.members {
			if in[a] != in[b] {
				n.cut[[2]string{a, b}] = true
			}
		}
	}
}

// cutLink cuts the link from one node to another, in that direction only.
func (n *network) cutLink(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[[2]string{from, to}] = true
}

// heal restores every link.
func (n *network) heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut = map[[2]string]bool{}
}

func (n *network) setFaults(f *faults) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.faults = f
}

func (n *network) target(from, to string) (*member, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cut[[2]string{from, to}] {
		return nil, errCut
	}
	_, alive := n.members[from]
	m, ok := n.members[to]
	if !alive || !ok {
		return nil, errUnreachable
	}
	return m, nil
}

// deliver hands one message from one node to another: handle calls the
// target's handler and returns its answer.
func (n *network) deliver(ctx context.Context, from, to string, handle func(*Node) any) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n.mu.Lock()
	f := n.faults
	n.mu.Unlock()
	var dropRequest, dropReply, duplicate bool
	if f != nil {
		dropRequest, dropReply, duplicate = chance(f.dropRequest), chance(f.dropReply), chance(f.duplicate)
		if err := sleep(ctx, randomDelay(f.maxDelay)); err != nil {
			return nil, err
		}
	}
	if dropRequest {
		return nil, lost(ctx)
	}
	reply, err := n.handle(from, to, handle)
	if errors.Is(err, errCut) {
		return nil, lost(ctx)
	}
	if err != nil {
		return nil, err
	}
	if duplicate {
		n.late.Add(1)
		go func() {
			defer n.late.Done()
			time.Sleep(randomDelay(f.maxDelay))
			n.handle(from, to, handle) // its answer goes nowhere
		}()
	}
	if dropReply {
		return nil, lost(ctx)
	}
	return reply, nil
}

// lost waits for a message that will never be answered: until ctx ends.
func lost(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func (n *network) handle(from, to string, handle func(*Node) any) (any, error) {
	m, err := n.target(from, to)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.down {
		return nil, errUnreachable
	}
	return handle(m.node), nil
}

func chance(p float64) bool { return p > 0 && rand.Float64() < p }

func randomDelay(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	return rand.N(max)
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// endpoint is the Transport that one node uses to reach the others.
type endpoint struct {
	net  *network
	from string
}

func (e endpoint) RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	reply, err := e.net.deliver(ctx, e.from, peer, func(n *Node) any { return n.HandleRequestVote(args) })
	if err != nil {
		return RequestVoteReply{}, err
	}
	return reply.(RequestVoteReply), nil
}

func (e endpoint) AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	e.net.appends.Add(1)
	e.net.entries.Add(int64(len(args.Entries)))
	reply, err := e.net.deliver(ctx, e.from, peer, func(n *Node) any { return n.HandleAppendEntries(args) })
	if err != nil {
		return AppendEntriesReply{}, err
	}
	return reply.(AppendEntriesReply), nil
}

func (e endpoint) InstallSnapshot(ctx context.Context, peer string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	reply, err := e.net.deliver(ctx, e.from, peer, func(n *Node) any { return n.HandleInstallSnapshot(args) })
	if err != nil {
		return InstallSnapshotReply{}, err
	}
	return reply.(InstallSnapshotReply), nil
}

// cluster is a set of nodes on one in-memory network.
type cluster struct {
	ids               []string
	snapshotThreshold int
	history           *history // if set, every state machine checks what it applies against it
	net               *network
	storage           map[string]*memStorage
}

func newCluster(t *testing.T, ids ...string) *cluster {
	return newSnapshottingCluster(t, 0, ids...)
}

// newSnapshottingCluster returns a cluster whose nodes take a snapshot
// every threshold entries.
func newSnapshottingCluster(t *testing.T, threshold int, ids ...string) *cluster {
	return startCluster(t, &cluster{ids: ids, snapshotThreshold: threshold})
}

// startCluster creates c's nodes, without starting them.
func startCluster(t *testing.T, c *cluster) *cluster {
	c.net = &network{members: map[string]*member{}, cut: map[[2]string]bool{}}
	c.storage = map[string]*memStorage{}
	for _, id := range c.ids {
		c.storage[id] = &memStorage{}
		c.net.members[id] = c.newMember(id)
	}
	t.Cleanup(c.stopAll)
	return c
}

// newMember creates node id from its saved State, with a new, empty state
// machine: memory is lost in a crash, only storage stays.
func (c *cluster) newMember(id string) *member {
	cfg := testTiming
	cfg.ID = id
	cfg.SnapshotThreshold = c.snapshotThreshold
	for _, other := range c.ids {
		if other != id {
			cfg.Peers = append(cfg.Peers, other)
		}
	}
	app := &recorder{history: c.history}
	node := mustNode(NewNode(cfg, endpoint{c.net, id}, c.storage[id], c.storage[id].saved(), app))
	return &member{node: node, app: app}
}

func mustNode(n *Node, err error) *Node {
	if err != nil {
		panic(err)
	}
	return n
}

// node returns the running node id, or nil if it is down.
func (c *cluster) node(id string) *Node {
	n, _ := c.member(id)
	return n
}

// app returns the state machine of the running node id, or nil if it is down.
func (c *cluster) app(id string) *recorder {
	_, app := c.member(id)
	return app
}

func (c *cluster) member(id string) (*Node, *recorder) {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	if m, ok := c.net.members[id]; ok {
		return m.node, m.app
	}
	return nil, nil
}

func (c *cluster) nodes(ids ...string) []*Node {
	var ns []*Node
	for _, id := range ids {
		ns = append(ns, c.node(id))
	}
	return ns
}

func (c *cluster) start() {
	for _, n := range c.nodes(c.ids...) {
		n.Start()
	}
}

// crash stops a node and takes it off the network. Its saved State stays.
func (c *cluster) crash(id string) {
	c.net.mu.Lock()
	m := c.net.members[id]
	delete(c.net.members, id)
	c.net.mu.Unlock()
	m.mu.Lock()
	m.down = true // no message reaches it from now on
	m.mu.Unlock()
	m.node.Stop()
}

// restart brings a crashed node back from its saved State.
func (c *cluster) restart(id string) {
	m := c.newMember(id)
	c.net.mu.Lock()
	c.net.members[id] = m
	c.net.mu.Unlock()
	m.node.Start()
}

func (c *cluster) stopAll() {
	c.net.mu.Lock()
	var ids []string
	for id := range c.net.members {
		ids = append(ids, id)
	}
	c.net.mu.Unlock()
	for _, id := range ids {
		c.crash(id)
	}
	c.net.late.Wait()
}

// propose sends command to the leader agreed on by the nodes ids and waits
// for it to commit. It returns what the leader's state machine returned.
func (c *cluster) propose(t *testing.T, ids []string, command string) any {
	t.Helper()
	leader := waitForLeader(t, c.nodes(ids...)...)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	v, err := c.node(leader.ID).Propose(ctx, json.RawMessage(command))
	if err != nil {
		t.Fatalf("propose %s on %s: %v", command, leader.ID, err)
	}
	return v
}

// waitApplied waits until every node in ids has applied exactly the
// commands in want, in order. Along the way it fails the test if a node
// ever applies anything that is not a prefix of want.
func (c *cluster) waitApplied(t *testing.T, want []string, ids ...string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		done := true
		for _, id := range ids {
			got := c.app(id).list()
			if len(got) > len(want) || !slices.Equal(got, want[:len(got)]) {
				t.Fatalf("%s applied %v, which does not match %v", id, got, want)
			}
			done = done && len(got) == len(want)
		}
		if done {
			return
		}
		if time.Now().After(deadline) {
			for _, id := range ids {
				t.Logf("%s applied %v", id, c.app(id).list())
			}
			t.Fatalf("not every node applied %v after 5s", want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func except(ids []string, drop string) []string {
	var rest []string
	for _, id := range ids {
		if id != drop {
			rest = append(rest, id)
		}
	}
	return rest
}

// waitForLeader waits until the nodes agree on a leader: exactly one of them
// is leader, and all of them are in its term and name it. Along the way it
// fails the test if two nodes are ever leader in the same term.
func waitForLeader(t *testing.T, nodes ...*Node) Status {
	t.Helper()
	leaders := map[int]string{} // term -> leader seen
	var last []Status
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		last = last[:0]
		for _, n := range nodes {
			s := n.Status()
			last = append(last, s)
			if s.Role == Leader {
				if other, ok := leaders[s.Term]; ok && other != s.ID {
					t.Fatalf("two leaders in term %d: %s and %s", s.Term, other, s.ID)
				}
				leaders[s.Term] = s.ID
			}
		}
		if leader, ok := agreedLeader(last); ok {
			return leader
		}
	}
	t.Fatalf("no agreed leader after 5s: %+v", last)
	return Status{}
}

func agreedLeader(statuses []Status) (Status, bool) {
	var leader Status
	found := 0
	for _, s := range statuses {
		if s.Role == Leader {
			leader = s
			found++
		}
	}
	if found != 1 {
		return Status{}, false
	}
	for _, s := range statuses {
		if s.Term != leader.Term || s.Leader != leader.ID {
			return Status{}, false
		}
	}
	return leader, true
}

func TestNetworkPartition(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3") // not started: just the network
	send := func(from, to string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		_, err := c.node(from).transport.RequestVote(ctx, to, RequestVoteArgs{CandidateID: from})
		return err
	}

	if err := send("n1", "n2"); err != nil {
		t.Fatalf("before partition: %v", err)
	}
	c.net.partition("n1")
	// A message across the partition is lost: the sender gets no answer.
	if err := send("n1", "n2"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("n1 -> n2 across partition: got %v, want a timeout", err)
	}
	if err := send("n3", "n1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("n3 -> n1 across partition: got %v, want a timeout", err)
	}
	if err := send("n2", "n3"); err != nil {
		t.Fatalf("n2 -> n3 on the same side: %v", err)
	}
	c.net.heal()
	if err := send("n1", "n2"); err != nil {
		t.Fatalf("after heal: %v", err)
	}
}

func TestElectsOneLeader(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	waitForLeader(t, c.nodes(c.ids...)...)
}

func TestLeaderStaysWhileHealthy(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	first := waitForLeader(t, c.nodes(c.ids...)...)
	time.Sleep(10 * testTiming.ElectionTimeoutMax) // heartbeats should prevent any new election
	if now := waitForLeader(t, c.nodes(c.ids...)...); now.ID != first.ID || now.Term != first.Term {
		t.Fatalf("leader changed from %+v to %+v with nothing wrong", first, now)
	}
}

func TestNewLeaderAfterCrash(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	old := waitForLeader(t, c.nodes(c.ids...)...)

	c.crash(old.ID)
	next := waitForLeader(t, c.nodes(except(c.ids, old.ID)...)...)
	if next.Term <= old.Term {
		t.Fatalf("new leader %+v should be in a later term than %+v", next, old)
	}

	c.restart(old.ID) // comes back as a follower
	if back := waitForLeader(t, c.nodes(c.ids...)...); back.Term < next.Term {
		t.Fatalf("after restart: %+v, want term >= %d", back, next.Term)
	}
}

func TestCutOffLeaderIsReplaced(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	old := waitForLeader(t, c.nodes(c.ids...)...)

	c.net.partition(old.ID)
	next := waitForLeader(t, c.nodes(except(c.ids, old.ID)...)...)
	if next.Term <= old.Term {
		t.Fatalf("new leader %+v should be in a later term than %+v", next, old)
	}
	// Cut off, the old leader has not heard of the new term yet.
	if s := c.node(old.ID).Status(); s.Role != Leader || s.Term != old.Term {
		t.Fatalf("cut-off leader: %+v, want still leader of term %d", s, old.Term)
	}

	c.net.heal() // it hears the newer term and steps down
	if final := waitForLeader(t, c.nodes(c.ids...)...); final.Term < next.Term {
		t.Fatalf("after heal: %+v, want term >= %d", final, next.Term)
	}
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.net.partition("n1")
	c.net.partition("n2") // now every node is alone
	c.start()
	time.Sleep(10 * testTiming.ElectionTimeoutMax)
	for _, id := range c.ids {
		s := c.node(id).Status()
		if s.Role == Leader {
			t.Fatalf("%s became leader alone: %+v", id, s)
		}
		if s.Term == 0 {
			t.Fatalf("%s never started an election", id)
		}
	}
}

func TestReplicatesToEveryNode(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	var want []string
	for i := 1; i <= 5; i++ {
		cmd := fmt.Sprintf(`"x%d"`, i)
		if v := c.propose(t, c.ids, cmd); v != i {
			t.Fatalf("propose %s returned %v, want position %d", cmd, v, i)
		}
		want = append(want, cmd)
	}
	c.waitApplied(t, want, c.ids...)
}

func TestProposeOnFollower(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	leader := waitForLeader(t, c.nodes(c.ids...)...)
	for _, id := range except(c.ids, leader.ID) {
		_, err := c.node(id).Propose(context.Background(), json.RawMessage(`"x"`))
		var notLeader *NotLeaderError
		if !errors.As(err, &notLeader) || notLeader.Leader != leader.ID {
			t.Fatalf("propose on follower %s: got %v, want NotLeaderError naming %s", id, err, leader.ID)
		}
	}
}

func TestFollowerCatchesUp(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	leader := waitForLeader(t, c.nodes(c.ids...)...)
	behind := except(c.ids, leader.ID)[0]
	c.crash(behind)

	// Two of three nodes are still a majority, so writes keep committing.
	up := except(c.ids, behind)
	want := []string{`"a"`, `"b"`, `"c"`}
	for _, cmd := range want {
		c.propose(t, up, cmd)
	}
	c.waitApplied(t, want, up...)

	c.restart(behind) // gets the entries it missed from the leader
	c.waitApplied(t, want, c.ids...)
}

func TestCommittedSurvivesLeaderCrash(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	c.propose(t, c.ids, `"before"`)
	old := waitForLeader(t, c.nodes(c.ids...)...)

	c.crash(old.ID)
	rest := except(c.ids, old.ID)
	c.propose(t, rest, `"after"`) // the new leader still has "before"
	c.waitApplied(t, []string{`"before"`, `"after"`}, rest...)

	c.restart(old.ID)
	c.waitApplied(t, []string{`"before"`, `"after"`}, c.ids...)
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	c.propose(t, c.ids, `"a"`)
	old := waitForLeader(t, c.nodes(c.ids...)...)

	// Cut off, the old leader still accepts a write but cannot commit it.
	c.net.partition(old.ID)
	result := make(chan error, 1)
	go func() {
		_, err := c.node(old.ID).Propose(context.Background(), json.RawMessage(`"lost"`))
		result <- err
	}()

	// The other two elect a new leader and keep going without it.
	rest := except(c.ids, old.ID)
	c.propose(t, rest, `"b"`)
	select {
	case err := <-result:
		t.Fatalf("write on the cut-off leader finished with %v, want it to wait", err)
	default:
	}

	// Back on the network, the old leader steps down, its uncommitted
	// entry is replaced by the new leader's, and its caller hears so.
	c.net.heal()
	select {
	case err := <-result:
		if !errors.Is(err, ErrLeadershipLost) {
			t.Fatalf("write on the old leader: got %v, want ErrLeadershipLost", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write on the old leader never finished")
	}
	c.waitApplied(t, []string{`"a"`, `"b"`}, c.ids...) // never "lost"
}

func TestRestartWholeCluster(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	want := []string{`"a"`, `"b"`, `"c"`}
	for _, cmd := range want {
		c.propose(t, c.ids, cmd)
	}
	c.waitApplied(t, want, c.ids...)

	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.restart(id) // starts with an empty state machine
	}
	c.waitApplied(t, want, c.ids...) // rebuilt from the saved logs
	c.propose(t, c.ids, `"d"`)
	c.waitApplied(t, append(want, `"d"`), c.ids...)
}

func TestReadIndex(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	c.propose(t, c.ids, `"a"`)
	leader := waitForLeader(t, c.nodes(c.ids...)...)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.node(leader.ID).ReadIndex(ctx); err != nil {
		t.Fatalf("read on the leader: %v", err)
	}
	for _, id := range except(c.ids, leader.ID) {
		var notLeader *NotLeaderError
		if err := c.node(id).ReadIndex(ctx); !errors.As(err, &notLeader) || notLeader.Leader != leader.ID {
			t.Fatalf("read on follower %s: got %v, want NotLeaderError naming %s", id, err, leader.ID)
		}
	}
}

func TestCutOffLeaderRefusesReads(t *testing.T) {
	c := newCluster(t, "n1", "n2", "n3")
	c.start()
	c.propose(t, c.ids, `"a"`)
	old := waitForLeader(t, c.nodes(c.ids...)...)

	// Cut off, the old leader still thinks it leads, but it cannot get a
	// majority to confirm that, so it must not answer reads. One read
	// starts waiting in the background now, so that it is surely waiting
	// by the time the network heals below. Started later, it could reach
	// the old leader after it has heard of the new one, and be refused
	// with a NotLeaderError instead.
	c.net.partition(old.ID)
	result := make(chan error, 1)
	go func() { result <- c.node(old.ID).ReadIndex(context.Background()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := c.node(old.ID).ReadIndex(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read on the cut-off leader: got %v, want a timeout", err)
	}

	// Meanwhile the others elect a new leader and commit a write the old
	// leader has not seen. Reads there are fine.
	rest := except(c.ids, old.ID)
	c.propose(t, rest, `"b"`)
	next := waitForLeader(t, c.nodes(rest...)...)
	if err := c.node(next.ID).ReadIndex(context.Background()); err != nil {
		t.Fatalf("read on the new leader: %v", err)
	}
	select {
	case err := <-result:
		t.Fatalf("read on the cut-off leader returned %v while it was still cut off", err)
	default:
	}

	// Back on the network, the old leader learns of the newer term and
	// gives up on the read that was waiting.
	c.net.heal()
	select {
	case err := <-result:
		if !errors.Is(err, ErrLeadershipLost) {
			t.Fatalf("waiting read on the old leader: got %v, want ErrLeadershipLost", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiting read on the old leader never finished")
	}
}

// commands returns n commands named after prefix, such as "a1", "a2".
func commands(prefix string, n int) []string {
	var cmds []string
	for i := 1; i <= n; i++ {
		cmds = append(cmds, fmt.Sprintf(`"%s%d"`, prefix, i))
	}
	return cmds
}

func TestSnapshotsTrimTheLog(t *testing.T) {
	c := newSnapshottingCluster(t, 5, "n1", "n2", "n3")
	c.start()
	want := commands("x", 20)
	for _, cmd := range want {
		c.propose(t, c.ids, cmd)
	}
	c.waitApplied(t, want, c.ids...)
	for _, id := range c.ids {
		saved := c.storage[id].saved()
		if saved.Snapshot.Index == 0 || len(saved.Log) >= 5 {
			t.Errorf("%s saved a snapshot up to %d and %d entries; want a snapshot and fewer than 5 entries",
				id, saved.Snapshot.Index, len(saved.Log))
		}
	}
}

func TestFollowerCatchesUpFromSnapshot(t *testing.T) {
	c := newSnapshottingCluster(t, 5, "n1", "n2", "n3")
	c.start()
	c.propose(t, c.ids, `"before"`)
	leader := waitForLeader(t, c.nodes(c.ids...)...)
	behind := except(c.ids, leader.ID)[0]
	c.waitApplied(t, []string{`"before"`}, behind)
	c.crash(behind)

	// While it is down, the others take snapshots and drop the entries it
	// is missing, so it can only catch up from a snapshot.
	up := except(c.ids, behind)
	want := append([]string{`"before"`}, commands("x", 20)...)
	for _, cmd := range want[1:] {
		c.propose(t, up, cmd)
	}
	c.waitApplied(t, want, up...)
	if s := c.node(leader.ID).Status(); s.SnapshotIndex <= 2 {
		t.Fatalf("leader did not drop old entries: %+v", s)
	}

	c.restart(behind)
	c.waitApplied(t, want, c.ids...)
	if c.app(behind).restored() == 0 {
		t.Fatalf("%s caught up without installing a snapshot", behind)
	}
	c.propose(t, c.ids, `"after"`) // and it keeps up from there
	c.waitApplied(t, append(want, `"after"`), c.ids...)
}

func TestRestartFromSnapshot(t *testing.T) {
	c := newSnapshottingCluster(t, 5, "n1", "n2", "n3")
	c.start()
	want := commands("x", 12)
	for _, cmd := range want {
		c.propose(t, c.ids, cmd)
	}
	c.waitApplied(t, want, c.ids...)

	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.restart(id) // restores its snapshot, then applies the entries after it
		if c.app(id).restored() != 1 {
			t.Fatalf("%s did not start from its snapshot", id)
		}
	}
	c.waitApplied(t, want, c.ids...)
	c.propose(t, c.ids, `"y"`)
	c.waitApplied(t, append(want, `"y"`), c.ids...)
}
