package raft

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// network runs a whole cluster in one process. RPCs are delivered by calling
// the target Node directly, and links can be cut to simulate partitions.
type network struct {
	mu    sync.Mutex
	nodes map[string]*Node
	cut   map[[2]string]bool // {from, to} pairs that drop every message
}

var errUnreachable = errors.New("unreachable")

// newCluster starts one Node per id, all connected through a shared network.
func newCluster(ids ...string) (*network, map[string]*Node) {
	net := &network{nodes: map[string]*Node{}, cut: map[[2]string]bool{}}
	for _, id := range ids {
		var peers []string
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}
		net.nodes[id] = NewNode(Config{
			ID:                 id,
			Peers:              peers,
			HeartbeatInterval:  10 * time.Millisecond,
			ElectionTimeoutMin: 50 * time.Millisecond,
			ElectionTimeoutMax: 100 * time.Millisecond,
		}, endpoint{net, id})
	}
	return net, net.nodes
}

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
	node, ok := n.nodes[to]
	if !ok || n.cut[[2]string{from, to}] {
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

func TestNetworkPartition(t *testing.T) {
	net, nodes := newCluster("n1", "n2", "n3")
	ctx := context.Background()
	send := func(from, to string) error {
		_, err := nodes[from].transport.RequestVote(ctx, to, RequestVoteArgs{CandidateID: from})
		return err
	}

	if err := send("n1", "n2"); err != nil {
		t.Fatalf("before partition: %v", err)
	}

	net.partition("n1")
	if err := send("n1", "n2"); !errors.Is(err, errUnreachable) {
		t.Fatalf("n1 -> n2 across partition: got %v, want errUnreachable", err)
	}
	if err := send("n3", "n1"); !errors.Is(err, errUnreachable) {
		t.Fatalf("n3 -> n1 across partition: got %v, want errUnreachable", err)
	}
	if err := send("n2", "n3"); err != nil {
		t.Fatalf("n2 -> n3 on the same side: %v", err)
	}

	net.heal()
	if err := send("n1", "n2"); err != nil {
		t.Fatalf("after heal: %v", err)
	}
}
