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
// replicate, kept as raw JSON so the log and RPCs stay readable.
type LogEntry struct {
	Term    int             `json:"term"`
	Command json.RawMessage `json:"command"`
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
}
