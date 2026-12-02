// Package raft keeps a log replicated across a cluster using the Raft
// consensus algorithm (https://raft.github.io/raft.pdf).
package raft

import (
	"sync"
	"time"
)

// Config holds a Node's settings.
type Config struct {
	ID    string
	Peers []string // the other nodes, as Transport addresses

	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration // each election timeout is random in [Min, Max)
	ElectionTimeoutMax time.Duration
}

// Node is one member of a Raft cluster.
//
// TODO(Days 4-9): election timer, heartbeats, log replication, commit, and
// handing committed entries to the store. Persist currentTerm, votedFor and
// log through internal/wal before replying to any RPC.
type Node struct {
	mu        sync.Mutex
	cfg       Config
	transport Transport

	// Persistent state on all servers (Raft paper, Figure 2).
	currentTerm int
	votedFor    string
	log         []LogEntry

	// Volatile state.
	role        Role
	commitIndex int
	lastApplied int
}

// NewNode returns a follower in term 0 with an empty log.
func NewNode(cfg Config, t Transport) *Node {
	return &Node{cfg: cfg, transport: t, role: Follower}
}

// HandleRequestVote answers a candidate asking for this node's vote.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	// TODO(Days 4-9): RequestVote receiver rules, Figure 2.
	return RequestVoteReply{Term: n.currentTerm}
}

// HandleAppendEntries answers a leader's heartbeat or replication request.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	// TODO(Days 4-9): AppendEntries receiver rules, Figure 2.
	return AppendEntriesReply{Term: n.currentTerm}
}
