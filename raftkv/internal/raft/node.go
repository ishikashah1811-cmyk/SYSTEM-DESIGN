// Package raft keeps a log replicated across a cluster using the Raft
// consensus algorithm (https://raft.github.io/raft.pdf).
//
// Leader election (section 5.2 of the paper): every node starts as a
// follower. A follower that hears nothing from a leader for an election
// timeout becomes a candidate in a new term and asks the others for their
// votes. A candidate with votes from a majority becomes leader and sends
// heartbeats so nobody else starts an election.
//
// Log replication (sections 5.3 and 5.4): only the leader accepts new
// commands. It appends each one to its log and sends it to the followers in
// AppendEntries. Once a majority of nodes have stored an entry, it is
// committed: it can never be lost or changed, and every node applies it to
// its state machine in log order.
//
// Up-to-date reads (section 8): before a read, the leader confirms with a
// majority that it is still the leader (ReadIndex), so it never answers
// from stale data after a newer leader has taken over.
//
// Snapshots (section 7): every SnapshotThreshold applied entries, a node
// saves a snapshot of its state machine and drops the log entries it
// covers, so the log does not grow forever. A follower that needs entries
// the leader has dropped gets the leader's snapshot instead.
package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"slices"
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

	// SnapshotThreshold is how many entries a node applies after its last
	// snapshot before it takes a new one. 0 means never.
	SnapshotThreshold int
}

// StateMachine is what the cluster replicates: every node applies the same
// committed commands to its own copy, in the same order. A Node calls these
// methods while holding its lock, so they must be quick and must not call
// back into the Node.
type StateMachine interface {
	// Apply applies one committed command and returns its result, which
	// Propose hands back to the caller.
	Apply(command json.RawMessage) any
	// Snapshot returns the whole state, as JSON.
	Snapshot() (json.RawMessage, error)
	// Restore replaces the whole state with a snapshot. If it fails, the
	// state must be left as it was.
	Restore(snapshot json.RawMessage) error
}

// NotLeaderError is returned by Propose on a node that is not the leader.
type NotLeaderError struct {
	Leader string // the leader's ID, or empty while unknown
}

func (e *NotLeaderError) Error() string {
	if e.Leader == "" {
		return "raft: not the leader, and no leader is known yet"
	}
	return "raft: not the leader, the leader is " + e.Leader
}

var (
	// ErrLeadershipLost means the node stopped being leader before it
	// finished: a command may still commit under the next leader, or it may
	// be dropped; a read was not confirmed.
	ErrLeadershipLost = errors.New("raft: lost leadership before finishing")
	ErrStopped        = errors.New("raft: node stopped")
)

// Limits on a single AppendEntries, so a follower that is far behind
// catches up in several messages instead of one huge one.
const (
	maxEntriesPerMessage = 64
	maxBytesPerMessage   = 1 << 20 // a message always carries at least one entry
)

// Node is one member of a Raft cluster. Its methods are safe for concurrent use.
type Node struct {
	mu        sync.Mutex
	cfg       Config
	transport Transport
	storage   Storage
	sm        StateMachine

	// Persistent state on all servers (Raft paper, Figure 2). It is saved
	// to storage before the node acts on it.
	currentTerm int
	votedFor    string
	snapshot    Snapshot   // stands in for every entry up to snapshot.Index
	log         []LogEntry // the entries after it: log[i] has index snapshot.Index+i+1

	// Volatile state on all servers.
	role             Role
	leaderID         string    // the leader of currentTerm, if known
	commitIndex      int       // highest log index known to be committed
	lastApplied      int       // highest log index applied to the state machine
	electionDeadline time.Time // a follower or candidate starts an election after this
	lastHeartbeat    time.Time // when this node, as leader, last sent AppendEntries

	// Volatile state on leaders, reset at each election.
	nextIndex  map[string]int  // per peer: index of the next entry to send it
	matchIndex map[string]int  // per peer: highest index known to be stored there
	waiters    map[int]*waiter // per log index: a Propose call waiting for it

	// Per peer: no new snapshot is sent to it before this time, because one
	// is on its way or the last one failed.
	snapshotBusy map[string]time.Time

	// At most one AppendEntries with entries is on its way to each peer.
	// While it is, new entries wait, and go out together in one message
	// once it is answered. Sending each new entry at once instead, while
	// earlier ones are still on their way, sends the same entries over and
	// over under load, since every message carries all that the peer has
	// not yet confirmed.
	inFlight map[string]int  // per peer: the number of the message with entries on its way
	sendNext map[string]bool // per peer: new entries are waiting for that message to be answered
	messages int             // numbers the messages with entries

	// Every round of AppendEntries the leader sends gets a number. A peer
	// that answers a message from round r in the leader's term still
	// accepted this node as leader after round r began.
	round      int
	ackedRound map[string]int // per peer: latest round it answered
	// A read waits for a round that begins after it does. Reads that
	// arrive while a round is on its way share the next one, which starts
	// once a majority has answered: one round at a time, however many
	// reads there are.
	readWaiting bool

	// changed is closed, and replaced, whenever something a waiting
	// ReadIndex checks may have changed.
	changed chan struct{}

	stop     chan struct{}
	stopOnce sync.Once
	stopped  bool
	wg       sync.WaitGroup // the timer loop and every message in flight

	// Every message this node sends uses a context derived from ctx, which
	// Stop cancels, so Stop never waits for a slow or lost message.
	ctx    context.Context
	cancel context.CancelFunc
}

// waiter is a Propose call waiting for its entry to be applied.
type waiter struct {
	term int // the term the entry was added in
	done chan proposeResult
}

type proposeResult struct {
	value any
	err   error
}

// NewNode returns a follower that resumes from saved, the State last stored
// in s, and replicates sm. Call Start to make the node take part in the
// cluster.
//
// sm starts from the saved snapshot, if there is one. The entries after it
// are applied again as the node learns they are committed, which rebuilds
// sm after a restart.
func NewNode(cfg Config, t Transport, s Storage, saved State, sm StateMachine) (*Node, error) {
	if saved.Snapshot.Index > 0 {
		if err := sm.Restore(saved.Snapshot.Data); err != nil {
			return nil, fmt.Errorf("raft: restoring the saved snapshot: %w", err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Node{
		ctx:         ctx,
		cancel:      cancel,
		cfg:         cfg,
		transport:   t,
		storage:     s,
		sm:          sm,
		currentTerm: saved.Term,
		votedFor:    saved.VotedFor,
		snapshot:    saved.Snapshot,
		log:         slices.Clone(saved.Log),
		commitIndex: saved.Snapshot.Index, // a snapshot only ever holds committed entries
		lastApplied: saved.Snapshot.Index,
		role:        Follower,
		waiters:     make(map[int]*waiter),
		changed:     make(chan struct{}),
		stop:        make(chan struct{}),
	}, nil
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

// Stop ends the timer, fails every Propose still waiting, gives up on the
// messages in flight and waits for them to finish.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		n.stopped = true
		n.failWaiters(ErrStopped)
		n.notify()
		n.mu.Unlock()
		close(n.stop)
		n.cancel()
	})
	n.wg.Wait()
}

// Status is a snapshot of what a node believes about the cluster.
type Status struct {
	ID            string `json:"id"`
	Role          Role   `json:"role"`
	Term          int    `json:"term"`
	Leader        string `json:"leader"` // empty while unknown
	LastIndex     int    `json:"lastIndex"`
	CommitIndex   int    `json:"commitIndex"`
	SnapshotIndex int    `json:"snapshotIndex"` // entries up to here are in the snapshot, not the log
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID: n.cfg.ID, Role: n.role, Term: n.currentTerm, Leader: n.leaderID,
		LastIndex: n.lastIndex(), CommitIndex: n.commitIndex, SnapshotIndex: n.snapshot.Index,
	}
}

// Propose adds command to the replicated log and waits until it is
// committed and applied, then returns what StateMachine.Apply returned for
// it. Only the leader accepts commands; any other node returns a
// *NotLeaderError.
//
// If ctx ends first, or the node loses leadership, Propose returns an
// error, but the command may still be committed later.
func (n *Node) Propose(ctx context.Context, command json.RawMessage) (any, error) {
	if isNoop(command) {
		return nil, errors.New("raft: empty command")
	}
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil, ErrStopped
	}
	if n.role != Leader {
		err := &NotLeaderError{Leader: n.leaderID}
		n.mu.Unlock()
		return nil, err
	}
	index := n.appendLocal(command)
	w := &waiter{term: n.currentTerm, done: make(chan proposeResult, 1)}
	n.waiters[index] = w
	n.advanceCommit() // a cluster of one commits straight away
	n.replicate()
	n.mu.Unlock()

	select {
	case r := <-w.done:
		return r.value, r.err
	case <-ctx.Done():
	}
	n.mu.Lock()
	if n.waiters[index] == w {
		delete(n.waiters, index)
	}
	n.mu.Unlock()
	select {
	case r := <-w.done: // it was applied just as ctx ended
		return r.value, r.err
	default:
		return nil, ctx.Err()
	}
}

// ReadIndex returns once this node can answer a read with up-to-date data:
// its state machine holds every command committed before ReadIndex was
// called, so a read made after it returns sees all of them. Only the
// leader can do this; any other node returns a *NotLeaderError.
//
// A leader that has been cut off from the others does not know that a
// newer leader may already have committed more writes. So before
// answering, it checks that a majority of nodes still accept it as leader
// (Raft paper, section 8). If it cannot, ReadIndex fails when ctx ends.
func (n *Node) ReadIndex(ctx context.Context) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	if n.role != Leader {
		return &NotLeaderError{Leader: n.leaderID}
	}
	term := n.currentTerm

	// 1. A new leader has every committed entry, but may not yet know how
	// far its log is committed. It knows once its first entry of this
	// term, the no-op added at election, has committed.
	if err := n.waitAsLeader(ctx, term, func() bool { return n.termAt(n.commitIndex) == term }); err != nil {
		return err
	}
	readIndex := n.commitIndex

	// 2. Confirm this node is still the leader: wait for a majority to
	// answer a round of AppendEntries that began after this read did.
	round := n.readRound()
	if err := n.waitAsLeader(ctx, term, func() bool { return n.acked(round) }); err != nil {
		return err
	}

	// 3. Wait until everything up to readIndex is applied. (The leader
	// applies each entry as soon as it commits, so this returns at once.)
	return n.waitAsLeader(ctx, term, func() bool { return n.lastApplied >= readIndex })
}

// readRound returns the number of a round of AppendEntries that begins
// after now. If a majority has answered the latest round, it starts a new
// one at once. Otherwise it returns the next round, which ack starts as
// soon as a majority answers the one on its way. Caller holds n.mu.
func (n *Node) readRound() int {
	if n.acked(n.round) {
		n.sendAppendEntries()
		return n.round
	}
	n.readWaiting = true
	return n.round + 1
}

// acked reports whether a majority, counting this node, has answered round
// or a later one. Caller holds n.mu.
func (n *Node) acked(round int) bool {
	count := 1
	for _, peer := range n.cfg.Peers {
		if n.ackedRound[peer] >= round {
			count++
		}
	}
	return count >= n.majority()
}

// waitAsLeader waits until done returns true, releasing n.mu while it
// waits. It fails if ctx ends, the node stops, or it stops being leader of
// term. Caller holds n.mu.
func (n *Node) waitAsLeader(ctx context.Context, term int, done func() bool) error {
	for {
		switch {
		case n.stopped:
			return ErrStopped
		case n.role != Leader || n.currentTerm != term:
			return ErrLeadershipLost
		case done():
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		}
		changed := n.changed
		n.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
		}
		n.mu.Lock()
	}
}

// notify wakes every waitAsLeader call so it checks again. Caller holds n.mu.
func (n *Node) notify() {
	close(n.changed)
	n.changed = make(chan struct{})
}

// run checks the timers several times per heartbeat: a leader sends
// AppendEntries every HeartbeatInterval, and any other node starts an
// election once its deadline passes.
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
				n.sendAppendEntries()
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
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeoutMin)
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
	n.nextIndex = make(map[string]int)
	n.matchIndex = make(map[string]int)
	n.ackedRound = make(map[string]int)
	n.snapshotBusy = make(map[string]time.Time)
	n.readWaiting = false
	n.inFlight = make(map[string]int)
	n.sendNext = make(map[string]bool)
	for _, peer := range n.cfg.Peers {
		n.nextIndex[peer] = n.lastIndex() + 1 // assume the peer is up to date until it says no
		n.matchIndex[peer] = 0
	}
	n.logf("became leader with %d of %d votes", votes, len(n.cfg.Peers)+1)

	// A leader may only count replicas to commit entries from its own term
	// (section 5.4.2). Starting the term with an empty entry commits every
	// older entry as soon as possible, together with this one (section 8).
	n.appendLocal(nil)
	n.advanceCommit()
	n.sendAppendEntries() // also claims the term before any follower times out
}

// appendLocal adds a new entry in the current term to the leader's own log
// and saves it. It returns the entry's index. Caller holds n.mu.
func (n *Node) appendLocal(command json.RawMessage) int {
	n.log = append(n.log, LogEntry{Term: n.currentTerm, Command: command})
	index := n.lastIndex()
	n.saveEntries(index, n.log[len(n.log)-1:])
	return index
}

// sendAppendEntries starts a new round: it sends every peer the entries it
// is missing. A peer that is up to date gets an empty message, which works
// as a heartbeat. Caller holds n.mu.
func (n *Node) sendAppendEntries() {
	n.lastHeartbeat = time.Now()
	n.round++
	for _, peer := range n.cfg.Peers {
		n.sendTo(peer, true)
	}
}

// replicate sends each peer the entries it is missing, except a peer that
// a message with entries is already on its way to: it gets them once that
// message is answered. Caller holds n.mu.
func (n *Node) replicate() {
	for _, peer := range n.cfg.Peers {
		n.sendTo(peer, false)
	}
}

// sendTo sends peer the entries from its nextIndex on, along with the
// index and term of the entry just before them, which the peer must
// already have. If a message with entries is already on its way to peer,
// the entries wait until it is answered; if now is true, peer gets a
// message without entries in the meantime, which keeps it from starting
// an election and shows whether it still accepts this node as leader.
// Caller holds n.mu.
func (n *Node) sendTo(peer string, now bool) {
	busy := n.inFlight[peer] != 0
	if busy && !now {
		n.sendNext[peer] = true
		return
	}
	if !busy {
		// This message, or the snapshot, carries everything that waited.
		delete(n.sendNext, peer)
	}
	next := n.nextIndex[peer]
	var entries []LogEntry
	if next <= n.snapshot.Index {
		// The entries this peer needs were dropped when the last snapshot
		// was taken, so send it the snapshot instead.
		if time.Now().After(n.snapshotBusy[peer]) {
			n.sendSnapshot(peer)
			return
		}
		// One is already on its way, which can take a while, or the last
		// one failed a moment ago. Meanwhile, an empty AppendEntries keeps
		// the peer from starting an election. It will not match the peer's
		// log yet, and that answer is ignored.
		next = n.snapshot.Index + 1
	} else if !busy {
		missing := n.log[next-n.snapshot.Index-1:]
		count, size := 0, 0
		for count < len(missing) && count < maxEntriesPerMessage {
			size += len(missing[count].Command)
			if count > 0 && size > maxBytesPerMessage {
				break
			}
			count++
		}
		entries = slices.Clone(missing[:count]) // a copy: it is sent after n.mu is released
	}
	args := AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: next - 1,
		PrevLogTerm:  n.termAt(next - 1),
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	id := 0
	if len(entries) > 0 {
		n.messages++
		id = n.messages
		n.inFlight[peer] = id
	}
	term, round := n.currentTerm, n.round
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeoutMin)
		defer cancel()
		reply, err := n.transport.AppendEntries(ctx, peer, args)
		n.mu.Lock()
		defer n.mu.Unlock()
		if id != 0 && n.inFlight[peer] == id {
			delete(n.inFlight, peer)
		}
		if err != nil {
			return // the next heartbeat tries again
		}
		if n.stopped || n.seeTerm(reply.Term) {
			return // a newer term means another leader took over
		}
		if n.role != Leader || n.currentTerm != term {
			return
		}
		n.ack(peer, round)
		n.handleAppendReply(peer, args, reply)
		if n.sendNext[peer] {
			n.sendTo(peer, false) // the entries that waited for this answer
		}
	}()
}

// sendSnapshot sends peer this node's latest snapshot. Caller holds n.mu.
func (n *Node) sendSnapshot(peer string) {
	timeout := n.snapshotTimeout(len(n.snapshot.Data))
	n.snapshotBusy[peer] = time.Now().Add(timeout)
	// The snapshot's data is never changed, only replaced, so it can be
	// sent after n.mu is released without a copy.
	args := InstallSnapshotArgs{Term: n.currentTerm, LeaderID: n.cfg.ID, Snapshot: n.snapshot}
	term, round := n.currentTerm, n.round
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, timeout)
		defer cancel()
		reply, err := n.transport.InstallSnapshot(ctx, peer, args)
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.stopped || n.role != Leader || n.currentTerm != term {
			return
		}
		// A peer that is down would otherwise be sent the whole snapshot
		// again at every heartbeat. Try again after an election timeout.
		retryLater := time.Now().Add(n.cfg.ElectionTimeoutMax)
		if err != nil {
			n.snapshotBusy[peer] = retryLater
			return
		}
		if n.seeTerm(reply.Term) {
			return
		}
		n.ack(peer, round)
		if !reply.Success {
			n.snapshotBusy[peer] = retryLater
			return
		}
		delete(n.snapshotBusy, peer)
		n.logf("%s installed a snapshot up to index %d", peer, args.Snapshot.Index)
		if index := args.Snapshot.Index; index > n.matchIndex[peer] {
			n.matchIndex[peer] = index
			n.advanceCommit()
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		if n.nextIndex[peer] <= n.lastIndex() {
			n.sendTo(peer, false) // the entries after the snapshot
		}
	}()
}

// snapshotTimeout is how long the leader waits for a follower to answer a
// snapshot of size bytes: ten election timeouts for the follower to install
// it, plus a second per megabyte to send it. With no answer by then, the
// snapshot or the answer was most likely lost, and a newer snapshot is sent
// instead. Until then, nothing more can be sent to that follower: the
// entries it needs are gone from the log, so the wait must not be long.
func (n *Node) snapshotTimeout(size int) time.Duration {
	return 10*n.cfg.ElectionTimeoutMax + time.Duration(size)*time.Second/(1<<20)
}

// ack records that peer answered a message from round in the current term.
// Any answer, even a refusal because the logs differ, shows the peer still
// accepted this node as leader. Caller holds n.mu.
func (n *Node) ack(peer string, round int) {
	if round > n.ackedRound[peer] {
		n.ackedRound[peer] = round
		n.notify()
		if n.readWaiting && n.acked(n.round) {
			n.readWaiting = false
			n.sendAppendEntries() // the round the waiting reads need
		}
	}
}

// handleAppendReply updates what the leader knows about peer from its
// answer to args. Messages can arrive and be answered out of order, so a
// reply only ever moves matchIndex forward. Caller holds n.mu.
func (n *Node) handleAppendReply(peer string, args AppendEntriesArgs, reply AppendEntriesReply) {
	if reply.Success {
		if match := args.PrevLogIndex + len(args.Entries); match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
			n.advanceCommit()
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		if n.nextIndex[peer] <= n.lastIndex() {
			n.sendTo(peer, false) // more to send: do not wait for the next heartbeat
		}
		return
	}
	// The peer's log does not match at PrevLogIndex. Unless a newer reply
	// has already moved nextIndex, back up to where the peer says its log
	// stops matching, but never below what it is known to hold.
	if n.nextIndex[peer] != args.PrevLogIndex+1 {
		return
	}
	n.nextIndex[peer] = max(n.matchIndex[peer]+1, 1, min(reply.ConflictIndex, args.PrevLogIndex))
	n.sendTo(peer, false)
}

// advanceCommit commits the highest entry of the current term that a
// majority of nodes have stored, and with it every entry before it. Caller
// holds n.mu.
func (n *Node) advanceCommit() {
	// Entries from older terms are never committed by counting replicas
	// (section 5.4.2, Figure 8); they commit along with a newer entry.
	for index := n.lastIndex(); index > n.commitIndex && n.termAt(index) == n.currentTerm; index-- {
		count := 1 // the leader itself
		for _, peer := range n.cfg.Peers {
			if n.matchIndex[peer] >= index {
				count++
			}
		}
		if count >= n.majority() {
			n.commitIndex = index
			n.applyCommitted()
			n.notify()
			return
		}
	}
}

// applyCommitted applies every committed entry not yet applied, in order,
// and answers the Propose calls waiting for them. Then it takes a snapshot
// if enough entries have been applied since the last one. Caller holds n.mu.
func (n *Node) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		entry := n.log[n.lastApplied-n.snapshot.Index-1]
		var value any
		if !isNoop(entry.Command) {
			value = n.sm.Apply(entry.Command)
		}
		if w, ok := n.waiters[n.lastApplied]; ok {
			delete(n.waiters, n.lastApplied)
			if w.term == entry.Term {
				w.done <- proposeResult{value: value}
			} else { // another leader's entry replaced the one proposed here
				w.done <- proposeResult{err: ErrLeadershipLost}
			}
		}
	}
	if t := n.cfg.SnapshotThreshold; t > 0 && n.lastApplied-n.snapshot.Index >= t {
		n.takeSnapshot()
	}
}

// takeSnapshot saves the state machine as it is now, after applying every
// entry up to lastApplied, and drops those entries from the log. Caller
// holds n.mu.
func (n *Node) takeSnapshot() {
	data, err := n.sm.Snapshot()
	if err != nil {
		n.logf("cannot take a snapshot: %v", err)
		return
	}
	index := n.lastApplied
	snap := Snapshot{Index: index, Term: n.termAt(index), Data: data}
	n.log = slices.Clone(n.log[index-n.snapshot.Index:]) // a new array, so the old one can be freed
	n.snapshot = snap
	n.saveAll()
	n.logf("took a snapshot up to index %d", index)
}

// failWaiters answers every waiting Propose call with err. Caller holds n.mu.
func (n *Node) failWaiters(err error) {
	for index, w := range n.waiters {
		w.done <- proposeResult{err: err}
		delete(n.waiters, index)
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
	n.followLeader(args.LeaderID)

	// The log must already hold the entry just before the new ones. If it
	// does not, say where to retry from.
	if args.PrevLogIndex < 0 {
		return AppendEntriesReply{Term: n.currentTerm}
	}
	if args.PrevLogIndex > n.lastIndex() {
		return AppendEntriesReply{Term: n.currentTerm, ConflictIndex: n.lastIndex() + 1} // log too short
	}
	prev, entries := args.PrevLogIndex, args.Entries
	if prev < n.snapshot.Index {
		// Everything in the snapshot is committed, so it matches the
		// leader's log: skip the entries it already covers.
		skip := min(n.snapshot.Index-prev, len(entries))
		prev, entries = n.snapshot.Index, entries[skip:]
	} else if term := n.termAt(prev); term != args.PrevLogTerm {
		// Skip back over every entry of the wrong term at once.
		first := prev
		for first > n.snapshot.Index+1 && n.termAt(first-1) == term {
			first--
		}
		return AppendEntriesReply{Term: n.currentTerm, ConflictIndex: first}
	}

	// Skip the entries the log already has. At the first one that differs,
	// drop it and everything after it, then append the leader's entries.
	// Entries that match are never dropped: this message may be older than
	// one already handled.
	for i, entry := range entries {
		index := prev + 1 + i
		if index <= n.lastIndex() && n.termAt(index) == entry.Term {
			continue
		}
		if index <= n.lastIndex() {
			n.logf("dropping entries %d to %d, they conflict with the leader", index, n.lastIndex())
		}
		n.log = append(n.log[:index-n.snapshot.Index-1], entries[i:]...)
		n.saveEntries(index, entries[i:])
		break
	}

	// Everything up to the last entry in this message now matches the
	// leader, so whatever the leader has committed of it is committed here.
	if commit := min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries)); commit > n.commitIndex {
		n.commitIndex = commit
		n.applyCommitted()
	}
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// HandleInstallSnapshot answers a leader that sends its snapshot because
// this node needs entries the leader no longer has (Raft paper, Figure 13).
func (n *Node) HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.seeTerm(args.Term)
	if args.Term < n.currentTerm {
		return InstallSnapshotReply{Term: n.currentTerm} // a leader from an older term
	}
	n.followLeader(args.LeaderID)

	snap := args.Snapshot
	if snap.Index <= n.lastApplied {
		// Everything it covers is already applied here. Installing it would
		// take the state machine back in time.
		return InstallSnapshotReply{Term: n.currentTerm, Success: true}
	}
	if err := n.sm.Restore(snap.Data); err != nil {
		n.logf("cannot install the snapshot from %s: %v", args.LeaderID, err)
		return InstallSnapshotReply{Term: n.currentTerm}
	}
	// Keep the entries after the snapshot if the log agrees with it there;
	// otherwise the whole log is out of date.
	if snap.Index <= n.lastIndex() && n.termAt(snap.Index) == snap.Term {
		n.log = slices.Clone(n.log[snap.Index-n.snapshot.Index:])
	} else {
		n.log = nil
	}
	n.snapshot = snap
	n.commitIndex = max(n.commitIndex, snap.Index)
	n.lastApplied = snap.Index
	n.saveAll()
	n.logf("installed a snapshot from %s up to index %d", args.LeaderID, snap.Index)
	n.applyCommitted()
	return InstallSnapshotReply{Term: n.currentTerm, Success: true}
}

// followLeader records that leader leads the current term: it tells this
// node so by sending AppendEntries or InstallSnapshot. A candidate that
// lost to it gives up. Caller holds n.mu.
func (n *Node) followLeader(leader string) {
	n.role = Follower
	if n.leaderID != leader {
		n.leaderID = leader
		n.logf("following %s", leader)
	}
	n.resetElectionTimer()
}

// seeTerm applies the rule for all servers: on seeing a newer term, adopt
// it and become a follower. It reports whether term was newer. Caller holds n.mu.
func (n *Node) seeTerm(term int) bool {
	if term <= n.currentTerm {
		return false
	}
	if n.role != Follower {
		n.logf("stepping down, saw term %d", term)
	}
	// A candidate keeps its election deadline: Raft moves it only when a
	// node starts an election, grants a vote or hears from the leader. If
	// the newer term came from a candidate whose log is behind, this node
	// refuses it and may be the one that can win, so it must not wait any
	// longer. A leader has no deadline running, so it gets a new one, or
	// it would start an election at once.
	if n.role == Leader {
		n.resetElectionTimer()
		n.failWaiters(ErrLeadershipLost)
		n.notify() // a waiting ReadIndex fails
	}
	n.role = Follower
	n.currentTerm = term
	n.votedFor = ""
	n.leaderID = ""
	n.persist()
	return true
}

// persist saves currentTerm and votedFor, saveEntries saves log entries,
// and saveAll saves everything. A node must never act on state it could
// forget in a crash, so if saving fails they stop the program; on restart
// the node resumes from the last state that was saved. Caller holds n.mu.
func (n *Node) persist() {
	if err := n.storage.SaveTermAndVote(n.currentTerm, n.votedFor); err != nil {
		log.Fatalf("%s: cannot save term and vote: %v", n.cfg.ID, err)
	}
}

func (n *Node) saveEntries(from int, entries []LogEntry) {
	if err := n.storage.SaveEntries(from, entries); err != nil {
		log.Fatalf("%s: cannot save log entries: %v", n.cfg.ID, err)
	}
}

func (n *Node) saveAll() {
	st := State{Term: n.currentTerm, VotedFor: n.votedFor, Snapshot: n.snapshot, Log: n.log}
	if err := n.storage.SaveAll(st); err != nil {
		log.Fatalf("%s: cannot save snapshot and log: %v", n.cfg.ID, err)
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

// Log indexes start at 1 and keep counting up after a snapshot: the entry
// at index i is n.log[i-n.snapshot.Index-1].

// lastIndex returns the index of the last entry, in the log or, if the log
// is empty, in the snapshot. It is 0 when there are neither.
func (n *Node) lastIndex() int {
	return n.snapshot.Index + len(n.log)
}

// lastLog returns the index and term of the last entry.
func (n *Node) lastLog() (index, term int) {
	return n.lastIndex(), n.termAt(n.lastIndex())
}

// termAt returns the term of the entry at index, which must not be before
// the snapshot's last entry. It is 0 for index 0.
func (n *Node) termAt(index int) int {
	if index == n.snapshot.Index {
		return n.snapshot.Term
	}
	return n.log[index-n.snapshot.Index-1].Term
}

// logf logs an event with the node's ID and current term. Caller holds n.mu.
func (n *Node) logf(format string, args ...any) {
	log.Printf("%s: term %d, "+format, append([]any{n.cfg.ID, n.currentTerm}, args...)...)
}
