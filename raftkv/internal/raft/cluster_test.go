package raft

import (
	"context"
	"errors"
	"sync"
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

func (m *memStorage) Save(s State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = s
	return nil
}

func (m *memStorage) saved() State {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state
}

// network delivers RPCs between nodes in one process by calling the target
// node directly. Links can be cut, and a crashed node is taken off it.
type network struct {
	mu    sync.Mutex
	nodes map[string]*Node
	cut   map[[2]string]bool // {from, to} pairs that drop every message
}

var errUnreachable = errors.New("unreachable")

// partition cuts every link between a node in group and a node outside it.
func (n *network) partition(group ...string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	in := map[string]bool{}
	for _, id := range group {
		in[id] = true
	}
	for a := range n.nodes {
		for b := range n.nodes {
			if in[a] != in[b] {
				n.cut[[2]string{a, b}] = true
			}
		}
	}
}

// heal restores every link.
func (n *network) heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut = map[[2]string]bool{}
}

func (n *network) target(from, to string) (*Node, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	_, alive := n.nodes[from]
	node, ok := n.nodes[to]
	if !alive || !ok || n.cut[[2]string{from, to}] {
		return nil, errUnreachable
	}
	return node, nil
}

// endpoint is the Transport that one node uses to reach the others.
type endpoint struct {
	net  *network
	from string
}

func (e endpoint) RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	if err := ctx.Err(); err != nil {
		return RequestVoteReply{}, err
	}
	node, err := e.net.target(e.from, peer)
	if err != nil {
		return RequestVoteReply{}, err
	}
	return node.HandleRequestVote(args), nil
}

func (e endpoint) AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	if err := ctx.Err(); err != nil {
		return AppendEntriesReply{}, err
	}
	node, err := e.net.target(e.from, peer)
	if err != nil {
		return AppendEntriesReply{}, err
	}
	return node.HandleAppendEntries(args), nil
}

// cluster is a set of nodes on one in-memory network.
type cluster struct {
	ids     []string
	net     *network
	storage map[string]*memStorage
}

func newCluster(t *testing.T, ids ...string) *cluster {
	c := &cluster{
		ids:     ids,
		net:     &network{nodes: map[string]*Node{}, cut: map[[2]string]bool{}},
		storage: map[string]*memStorage{},
	}
	for _, id := range ids {
		c.storage[id] = &memStorage{}
		c.net.nodes[id] = c.newNode(id)
	}
	t.Cleanup(c.stopAll)
	return c
}

func (c *cluster) newNode(id string) *Node {
	cfg := testTiming
	cfg.ID = id
	for _, other := range c.ids {
		if other != id {
			cfg.Peers = append(cfg.Peers, other)
		}
	}
	return NewNode(cfg, endpoint{c.net, id}, c.storage[id], c.storage[id].saved())
}

func (c *cluster) node(id string) *Node {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	return c.net.nodes[id]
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
	n := c.net.nodes[id]
	delete(c.net.nodes, id)
	c.net.mu.Unlock()
	n.Stop()
}

// restart brings a crashed node back from its saved State.
func (c *cluster) restart(id string) {
	n := c.newNode(id)
	c.net.mu.Lock()
	c.net.nodes[id] = n
	c.net.mu.Unlock()
	n.Start()
}

func (c *cluster) stopAll() {
	c.net.mu.Lock()
	var ns []*Node
	for _, n := range c.net.nodes {
		ns = append(ns, n)
	}
	c.net.mu.Unlock()
	for _, n := range ns {
		n.Stop()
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
		_, err := c.node(from).transport.RequestVote(context.Background(), to, RequestVoteArgs{CandidateID: from})
		return err
	}

	if err := send("n1", "n2"); err != nil {
		t.Fatalf("before partition: %v", err)
	}
	c.net.partition("n1")
	if err := send("n1", "n2"); !errors.Is(err, errUnreachable) {
		t.Fatalf("n1 -> n2 across partition: got %v, want errUnreachable", err)
	}
	if err := send("n3", "n1"); !errors.Is(err, errUnreachable) {
		t.Fatalf("n3 -> n1 across partition: got %v, want errUnreachable", err)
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
	if now := waitForLeader(t, c.nodes(c.ids...)...); now != first {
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
