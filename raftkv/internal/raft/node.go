// Package raft keeps a log replicated across a cluster using the Raft
// consensus algorithm (https://raft.github.io/raft.pdf).
//
// So far it implements leader election (section 5.2 of the paper). Every
// node starts as a follower. A follower that hears nothing from a leader for
// an election timeout becomes a candidate in a new term and asks the others
// for their votes. A candidate with votes from a majority becomes leader and
// sends heartbeats so nobody else starts an election. Log replication and
// commit come next.
package raft

import (
	"context"
	"log"
	"math/rand/v2"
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

// Node is one member of a Raft cluster. Its methods are safe for concurrent use.
type Node struct {
	mu        sync.Mutex
	cfg       Config
	transport Transport
	storage   Storage

	// Persistent state on all servers (Raft paper, Figure 2). currentTerm
	// and votedFor are saved to storage before the node acts on them. The
	// log joins them when replication is added.
	currentTerm int
	votedFor    string
	log         []LogEntry

	// Volatile state.
	role             Role
	leaderID         string // the leader of currentTerm, if known
	commitIndex      int
	lastApplied      int
	electionDeadline time.Time // a follower or candidate starts an election after this
	lastHeartbeat    time.Time // when this node, as leader, last sent heartbeats

	stop     chan struct{}
	stopOnce sync.Once
	stopped  bool
	wg       sync.WaitGroup // the timer loop and every message in flight
}

// NewNode returns a follower that resumes from saved, the State last stored
// in s. Call Start to make it take part in elections.
func NewNode(cfg Config, t Transport, s Storage, saved State) *Node {
	return &Node{
		cfg:         cfg,
		transport:   t,
		storage:     s,
		currentTerm: saved.Term,
		votedFor:    saved.VotedFor,
		role:        Follower,
		stop:        make(chan struct{}),
	}
}

// Start begins the election timer. Call Stop to end it.
func (n *Node) Start() {
	c := n.cfg
	if c.HeartbeatInterval <= 0 || c.ElectionTimeoutMin <= c.HeartbeatInterval || c.ElectionTimeoutMax <= c.ElectionTimeoutMin {
		panic("raft: need 0 < HeartbeatInterval < ElectionTimeoutMin < ElectionTimeoutMax")
	}
	n.mu.Lock()
	n.resetElectionTimer()
	n.mu.Unlock()
	n.wg.Add(1)
	go n.run()
}

// Stop ends the timer, makes the node ignore replies still on their way,
// and waits for the messages in flight to finish.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		n.stopped = true
		n.mu.Unlock()
		close(n.stop)
	})
	n.wg.Wait()
}

// Status is a snapshot of what a node believes about the cluster.
type Status struct {
	ID     string `json:"id"`
	Role   Role   `json:"role"`
	Term   int    `json:"term"`
	Leader string `json:"leader"` // empty while unknown
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{ID: n.cfg.ID, Role: n.role, Term: n.currentTerm, Leader: n.leaderID}
}

// run checks the timers several times per heartbeat: a leader sends
// heartbeats every HeartbeatInterval, and any other node starts an election
// once its deadline passes.
func (n *Node) run() {
	defer n.wg.Done()
	ticker := time.NewTicker(max(n.cfg.HeartbeatInterval/5, time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-ticker.C:
		}
		n.mu.Lock()
		switch {
		case n.stopped:
		case n.role == Leader:
			if time.Since(n.lastHeartbeat) >= n.cfg.HeartbeatInterval {
				n.sendHeartbeats()
			}
		case time.Now().After(n.electionDeadline):
			n.startElection()
		}
		n.mu.Unlock()
	}
}

// startElection makes this node a candidate in a new term, votes for
// itself and asks every peer for its vote. Caller holds n.mu.
func (n *Node) startElection() {
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.cfg.ID
	n.leaderID = ""
	n.persist()
	n.resetElectionTimer() // if this election is split, try again later
	n.logf("starting an election")

	term := n.currentTerm
	lastIndex, lastTerm := n.lastLog()
	args := RequestVoteArgs{Term: term, CandidateID: n.cfg.ID, LastLogIndex: lastIndex, LastLogTerm: lastTerm}
	votes := 1
	if votes >= n.majority() {
		n.becomeLeader(votes) // a cluster of one
		return
	}
	for _, peer := range n.cfg.Peers {
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeoutMin)
			defer cancel()
			reply, err := n.transport.RequestVote(ctx, peer, args)
			if err != nil {
				return // unreachable or too slow: no vote
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.stopped || n.seeTerm(reply.Term) {
				return
			}
			if n.role != Candidate || n.currentTerm != term || !reply.VoteGranted {
				return // this election is over, or the peer said no
			}
			votes++
			if votes == n.majority() {
				n.becomeLeader(votes)
			}
		}()
	}
}

// becomeLeader is called with the vote that gave this node a majority.
// Caller holds n.mu.
func (n *Node) becomeLeader(votes int) {
	n.role = Leader
	n.leaderID = n.cfg.ID
	n.logf("became leader with %d of %d votes", votes, len(n.cfg.Peers)+1)
	n.sendHeartbeats() // claim the term before any follower times out
}

// sendHeartbeats sends an empty AppendEntries to every peer, which tells it
// this node is still leader so it does not start an election. Caller holds n.mu.
func (n *Node) sendHeartbeats() {
	n.lastHeartbeat = time.Now()
	// TODO(replication): send each peer the entries it is missing, starting
	// at its nextIndex, instead of an empty heartbeat at the end of the log.
	lastIndex, lastTerm := n.lastLog()
	args := AppendEntriesArgs{
		Term: n.currentTerm, LeaderID: n.cfg.ID,
		PrevLogIndex: lastIndex, PrevLogTerm: lastTerm, LeaderCommit: n.commitIndex,
	}
	for _, peer := range n.cfg.Peers {
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeoutMin)
			defer cancel()
			reply, err := n.transport.AppendEntries(ctx, peer, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if !n.stopped {
				n.seeTerm(reply.Term) // a newer term means another leader took over
			}
		}()
	}
}

// HandleRequestVote answers a candidate asking for this node's vote, using
// the receiver rules in Figure 2 of the Raft paper.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.seeTerm(args.Term)
	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm} // a candidate from an older term
	}
	// One vote per term, and only for a candidate whose log is at least as
	// up to date as this node's (section 5.4.1), so that every leader has
	// all the committed entries.
	lastIndex, lastTerm := n.lastLog()
	upToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)
	if (n.votedFor != "" && n.votedFor != args.CandidateID) || !upToDate {
		return RequestVoteReply{Term: n.currentTerm}
	}
	if n.votedFor != args.CandidateID {
		n.votedFor = args.CandidateID
		n.persist() // before the vote leaves this node
	}
	n.resetElectionTimer()
	return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
}

// HandleAppendEntries answers a leader's heartbeat or replication request,
// using the receiver rules in Figure 2 of the Raft paper.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.seeTerm(args.Term)
	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm} // a leader from an older term
	}
	// The sender leads this term. A candidate that lost to it gives up.
	n.role = Follower
	if n.leaderID != args.LeaderID {
		n.leaderID = args.LeaderID
		n.logf("following %s", args.LeaderID)
	}
	n.resetElectionTimer()

	// The log must already hold the entry just before the new ones.
	if args.PrevLogIndex < 0 || args.PrevLogIndex > len(n.log) ||
		(args.PrevLogIndex > 0 && n.log[args.PrevLogIndex-1].Term != args.PrevLogTerm) {
		return AppendEntriesReply{Term: n.currentTerm}
	}
	if len(args.Entries) > 0 {
		// TODO(replication): drop conflicting entries, append the new ones
		// and advance commitIndex (rules 3-5). Until then, refuse entries.
		return AppendEntriesReply{Term: n.currentTerm}
	}
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// seeTerm applies the rule for all servers: on seeing a newer term, adopt
// it and become a follower. It reports whether term was newer. Caller holds n.mu.
func (n *Node) seeTerm(term int) bool {
	if term <= n.currentTerm {
		return false
	}
	if n.role != Follower {
		n.logf("stepping down, saw term %d", term)
		n.resetElectionTimer()
	}
	n.role = Follower
	n.currentTerm = term
	n.votedFor = ""
	n.leaderID = ""
	n.persist()
	return true
}

// persist saves currentTerm and votedFor. A node must never act on a term
// or vote it could forget in a crash, so if saving fails it stops the
// program; on restart it resumes from the last state that was saved.
// Caller holds n.mu.
func (n *Node) persist() {
	if err := n.storage.Save(State{Term: n.currentTerm, VotedFor: n.votedFor}); err != nil {
		log.Fatalf("%s: cannot save term and vote: %v", n.cfg.ID, err)
	}
}

// resetElectionTimer picks a new random election deadline. Random timeouts
// make it unlikely that two nodes start an election at the same moment and
// split the vote. Caller holds n.mu.
func (n *Node) resetElectionTimer() {
	timeout := n.cfg.ElectionTimeoutMin
	if spread := n.cfg.ElectionTimeoutMax - timeout; spread > 0 {
		timeout += rand.N(spread)
	}
	n.electionDeadline = time.Now().Add(timeout)
}

func (n *Node) majority() int {
	return (len(n.cfg.Peers)+1)/2 + 1
}

// lastLog returns the index and term of the last log entry, or 0, 0 for an
// empty log. Log indexes start at 1.
func (n *Node) lastLog() (index, term int) {
	if len(n.log) == 0 {
		return 0, 0
	}
	return len(n.log), n.log[len(n.log)-1].Term
}

// logf logs an event with the node's ID and current term. Caller holds n.mu.
func (n *Node) logf(format string, args ...any) {
	log.Printf("%s: term %d, "+format, append([]any{n.cfg.ID, n.currentTerm}, args...)...)
}
