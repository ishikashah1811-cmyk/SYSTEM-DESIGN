package raft

import (
	"encoding/json"
	"fmt"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("Role(%d)", int(r))
}

// MarshalText makes a Role appear as "follower", "candidate" or "leader" in JSON.
func (r Role) MarshalText() ([]byte, error) {
	return []byte(r.String()), nil
}

// LogEntry is one slot in the replicated log. Raft never looks inside
// Command: it is whatever the state machine (internal/store) asked to
// replicate, kept as raw JSON so the log and RPCs stay readable. A leader
// starts its term with an entry whose Command is empty (a no-op).
type LogEntry struct {
	Term    int             `json:"term"`
	Command json.RawMessage `json:"command"`
}

func isNoop(command json.RawMessage) bool {
	return len(command) == 0 || string(command) == "null"
}

// Snapshot is the state machine as it was after applying every entry up to
// Index. Once a node has one, it no longer needs those entries and drops
// them from its log.
type Snapshot struct {
	Index int             `json:"index"` // the last log index it covers; 0 means no snapshot
	Term  int             `json:"term"`  // the term of that entry
	Data  json.RawMessage `json:"data"`  // from StateMachine.Snapshot
}

type RequestVoteArgs struct {
	Term         int    `json:"term"`
	CandidateID  string `json:"candidateId"`
	LastLogIndex int    `json:"lastLogIndex"`
	LastLogTerm  int    `json:"lastLogTerm"`
}

type RequestVoteReply struct {
	Term        int  `json:"term"` // receiver's currentTerm, so the candidate can update itself
	VoteGranted bool `json:"voteGranted"`
}

type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     string     `json:"leaderId"`
	PrevLogIndex int        `json:"prevLogIndex"`
	PrevLogTerm  int        `json:"prevLogTerm"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leaderCommit"`
}

type AppendEntriesReply struct {
	Term    int  `json:"term"`    // receiver's currentTerm, so the leader can update itself
	Success bool `json:"success"` // follower had an entry matching PrevLogIndex and PrevLogTerm

	// On failure, where the follower's log stops matching: the leader
	// retries from this index instead of going back one entry at a time.
	ConflictIndex int `json:"conflictIndex,omitempty"`
}

// InstallSnapshotArgs carries the leader's snapshot to a follower that needs
// entries the leader has already dropped (Raft paper, section 7). It is
// sent in one piece, rather than in chunks as in the paper.
type InstallSnapshotArgs struct {
	Term     int      `json:"term"`
	LeaderID string   `json:"leaderId"`
	Snapshot Snapshot `json:"snapshot"`
}

type InstallSnapshotReply struct {
	Term int `json:"term"` // receiver's currentTerm, so the leader can update itself
	// Success means the follower now holds everything up to the snapshot's
	// index: it installed the snapshot, or already had all of it.
	Success bool `json:"success"`
}
