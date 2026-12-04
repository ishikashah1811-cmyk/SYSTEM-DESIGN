package raft

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// newTestNode returns an unstarted node with no peers, for calling its
// handlers directly, along with its storage and state machine.
func newTestNode(saved State) (*Node, *memStorage, *recorder) {
	st := &memStorage{state: saved}
	st.state.Log = slices.Clone(saved.Log)
	rec := &recorder{}
	cfg := testTiming
	cfg.ID = "me"
	return mustNode(NewNode(cfg, nil, st, saved, rec)), st, rec
}

func entry(term int, command string) LogEntry {
	return LogEntry{Term: term, Command: json.RawMessage(command)}
}

func TestRequestVoteRules(t *testing.T) {
	n, st, _ := newTestNode(State{Term: 2})
	for i, step := range []struct {
		args RequestVoteArgs
		want RequestVoteReply
	}{
		{RequestVoteArgs{Term: 1, CandidateID: "a"}, RequestVoteReply{Term: 2}},                    // older term
		{RequestVoteArgs{Term: 2, CandidateID: "a"}, RequestVoteReply{Term: 2, VoteGranted: true}}, // first vote this term
		{RequestVoteArgs{Term: 2, CandidateID: "b"}, RequestVoteReply{Term: 2}},                    // already voted for a
		{RequestVoteArgs{Term: 2, CandidateID: "a"}, RequestVoteReply{Term: 2, VoteGranted: true}}, // a asking again
		{RequestVoteArgs{Term: 3, CandidateID: "b"}, RequestVoteReply{Term: 3, VoteGranted: true}}, // new term, new vote
	} {
		if got := n.HandleRequestVote(step.args); got != step.want {
			t.Fatalf("step %d: %+v answered %+v, want %+v", i, step.args, got, step.want)
		}
	}
	if got := st.saved(); got.Term != 3 || got.VotedFor != "b" {
		t.Fatalf("saved %+v, want term 3 and a vote for b", got)
	}
}

func TestVoteOnlyForUpToDateLog(t *testing.T) {
	n, _, _ := newTestNode(State{Term: 5})
	n.log = []LogEntry{{Term: 1}, {Term: 3}} // last entry: index 2, term 3
	for i, c := range []struct {
		lastIndex, lastTerm int
		grant               bool
	}{
		{5, 2, false}, // longer, but its last entry is from an older term
		{1, 3, false}, // same last term, but shorter
		{2, 3, true},  // just as up to date
		{1, 4, true},  // a newer last term wins even if shorter
	} {
		term := 6 + i // a fresh term each time, so an earlier vote does not count
		r := n.HandleRequestVote(RequestVoteArgs{Term: term, CandidateID: "c", LastLogIndex: c.lastIndex, LastLogTerm: c.lastTerm})
		if r.VoteGranted != c.grant {
			t.Errorf("candidate log (index %d, term %d): granted %v, want %v", c.lastIndex, c.lastTerm, r.VoteGranted, c.grant)
		}
	}
}

func TestAppendEntriesRules(t *testing.T) {
	n, _, _ := newTestNode(State{Term: 2})
	n.role = Candidate

	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "old"}); r.Success || r.Term != 2 {
		t.Fatalf("from an older term: %+v", r)
	}
	if s := n.Status(); s.Role != Candidate {
		t.Fatalf("a leader from an older term stopped the election: %+v", s)
	}

	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 2, LeaderID: "L"}); !r.Success {
		t.Fatalf("heartbeat from this term's leader: %+v", r)
	}
	if s := n.Status(); s.Role != Follower || s.Leader != "L" {
		t.Fatalf("a candidate should follow this term's leader: %+v", s)
	}

	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 3, LeaderID: "M", PrevLogIndex: 1, PrevLogTerm: 1}); r.Success || r.Term != 3 || r.ConflictIndex != 1 {
		t.Fatalf("missing previous entry: %+v, want a retry from index 1", r)
	}
	if s := n.Status(); s.Term != 3 || s.Leader != "M" {
		t.Fatalf("should follow the newer leader: %+v", s)
	}
	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 3, LeaderID: "M", PrevLogIndex: -1}); r.Success {
		t.Fatalf("negative index accepted: %+v", r)
	}
}

func TestVoteSurvivesRestart(t *testing.T) {
	n, st, _ := newTestNode(State{})
	if r := n.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: "a"}); !r.VoteGranted {
		t.Fatalf("first vote refused: %+v", r)
	}
	restarted := mustNode(NewNode(n.cfg, nil, st, st.saved(), &recorder{}))
	if r := restarted.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: "b"}); r.VoteGranted {
		t.Fatal("voted twice in term 5 after a restart")
	}
}

func TestAppendEntriesFixesConflicts(t *testing.T) {
	// This follower kept entries 3 to 5 from a term-2 leader that never
	// committed them. The term-3 leader has different entries 3 and 4.
	old := []LogEntry{entry(1, `"a"`), entry(1, `"b"`), entry(2, `"x"`), entry(2, `"y"`), entry(2, `"z"`)}
	n, st, rec := newTestNode(State{Term: 2, Log: old})
	leaderLog := []LogEntry{entry(1, `"a"`), entry(1, `"b"`), entry(3, `"c"`), entry(3, `"d"`)}
	send := func(prev int, entries []LogEntry, commit int) AppendEntriesReply {
		return n.HandleAppendEntries(AppendEntriesArgs{
			Term: 3, LeaderID: "L", PrevLogIndex: prev, PrevLogTerm: leaderLog[prev-1].Term,
			Entries: entries, LeaderCommit: commit,
		})
	}

	// Entry 4 is from term 2 here, but term 3 at the leader. Every term-2
	// entry is suspect, so the leader should retry from the first one.
	if r := send(4, nil, 0); r.Success || r.ConflictIndex != 3 {
		t.Fatalf("mismatch at 4: %+v, want a retry from index 3", r)
	}
	// A leader whose entry 2 is from another term goes back to the start.
	r := n.HandleAppendEntries(AppendEntriesArgs{Term: 3, LeaderID: "L", PrevLogIndex: 2, PrevLogTerm: 9})
	if r.Success || r.ConflictIndex != 1 {
		t.Fatalf("mismatch at 2: %+v, want a retry from index 1", r)
	}
	if r := send(2, nil, 0); !r.Success {
		t.Fatalf("matching entry 2: %+v", r)
	}

	// From entry 3 on, the leader's entries replace the follower's.
	if r := send(2, leaderLog[2:], 4); !r.Success {
		t.Fatalf("replacing entries 3 to 5: %+v", r)
	}
	if !slices.EqualFunc(n.log, leaderLog, sameEntry) {
		t.Fatalf("log is %v, want %v", n.log, leaderLog)
	}
	if !slices.EqualFunc(st.saved().Log, leaderLog, sameEntry) {
		t.Fatalf("saved log is %v, want %v", st.saved().Log, leaderLog)
	}
	if s := n.Status(); s.CommitIndex != 4 {
		t.Fatalf("commit index %d, want 4", s.CommitIndex)
	}
	if got, want := rec.list(), []string{`"a"`, `"b"`, `"c"`, `"d"`}; !slices.Equal(got, want) {
		t.Fatalf("applied %v, want %v", got, want)
	}

	// A delayed copy of an older message must not cut off entry 4.
	if r := send(2, leaderLog[2:3], 3); !r.Success {
		t.Fatalf("old message: %+v", r)
	}
	if len(n.log) != 4 || n.Status().CommitIndex != 4 {
		t.Fatalf("old message changed the log: %v, %+v", n.log, n.Status())
	}
	// A log that is too short asks for the entries it lacks.
	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 3, LeaderID: "L", PrevLogIndex: 9, PrevLogTerm: 3}); r.Success || r.ConflictIndex != 5 {
		t.Fatalf("gap after the log: %+v, want a retry from index 5", r)
	}
}

func sameEntry(a, b LogEntry) bool {
	return a.Term == b.Term && string(a.Command) == string(b.Command)
}

func TestSingleNodeElectsItselfAndCommits(t *testing.T) {
	n, st, rec := newTestNode(State{})
	n.Start()
	defer n.Stop()
	waitForLeader(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if v, err := n.Propose(ctx, json.RawMessage(`"x"`)); err != nil || v != 1 {
		t.Fatalf("propose: %v, %v", v, err)
	}
	if got := rec.list(); !slices.Equal(got, []string{`"x"`}) {
		t.Fatalf("applied %v", got)
	}
	// The saved log holds the leader's empty first entry and then "x".
	if log := st.saved().Log; len(log) != 2 || !isNoop(log[0].Command) || string(log[1].Command) != `"x"` {
		t.Fatalf("saved log %v", log)
	}
}

// switchTransport reaches no peer while down. While up, every peer answers
// AppendEntries as a follower whose log matches.
type switchTransport struct{ up atomic.Bool }

func (*switchTransport) RequestVote(context.Context, string, RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, errUnreachable
}

func (s *switchTransport) AppendEntries(_ context.Context, _ string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	if !s.up.Load() {
		return AppendEntriesReply{}, errUnreachable
	}
	return AppendEntriesReply{Term: args.Term, Success: true}, nil
}

func (*switchTransport) InstallSnapshot(context.Context, string, InstallSnapshotArgs) (InstallSnapshotReply, error) {
	return InstallSnapshotReply{}, errUnreachable
}

func TestReadIndexNeedsMajority(t *testing.T) {
	tr := &switchTransport{}
	cfg := testTiming
	cfg.ID, cfg.Peers = "me", []string{"p1", "p2"}
	n := mustNode(NewNode(cfg, tr, &memStorage{}, State{}, &recorder{}))
	n.Start()
	defer n.Stop()
	n.mu.Lock()
	n.currentTerm = 1
	n.becomeLeader(2) // as if p1 had voted for it
	n.mu.Unlock()

	read := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		return n.ReadIndex(ctx)
	}
	// Its no-op has not committed, so it cannot know what is committed.
	if err := read(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("before any peer answers: got %v, want a timeout", err)
	}
	tr.up.Store(true)
	if err := read(); err != nil {
		t.Fatalf("with both peers answering: %v", err)
	}
	// Answers from before the read do not count: each read needs a new
	// round of answers from a majority.
	tr.up.Store(false)
	if err := read(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("after the peers stop answering: got %v, want a timeout", err)
	}
	if s := n.Status(); s.Role != Leader {
		t.Fatalf("it should still believe it leads: %+v", s)
	}
}

// snapshotOf returns a snapshot of a recorder that applied commands.
func snapshotOf(index, term int, commands ...string) Snapshot {
	data, _ := json.Marshal(commands)
	return Snapshot{Index: index, Term: term, Data: data}
}

func TestInstallSnapshotRules(t *testing.T) {
	n, st, rec := newTestNode(State{Term: 2, Log: []LogEntry{
		entry(1, `"a"`), entry(1, `"b"`), entry(2, `"c"`), entry(2, `"d"`),
	}})
	install := func(term int, snap Snapshot) InstallSnapshotReply {
		return n.HandleInstallSnapshot(InstallSnapshotArgs{Term: term, LeaderID: "L", Snapshot: snap})
	}

	if r := install(1, snapshotOf(2, 1, `"a"`, `"b"`)); r.Success || r.Term != 2 {
		t.Fatalf("from an older term: %+v", r)
	}

	// The log agrees with the snapshot at index 2, so entries 3 and 4 stay.
	if r := install(2, snapshotOf(2, 1, `"a"`, `"b"`)); !r.Success {
		t.Fatalf("snapshot up to 2: %+v", r)
	}
	if s := n.Status(); s.SnapshotIndex != 2 || s.LastIndex != 4 || s.CommitIndex != 2 {
		t.Fatalf("after snapshot up to 2: %+v", s)
	}
	if got := rec.list(); !slices.Equal(got, []string{`"a"`, `"b"`}) {
		t.Fatalf("state machine holds %v", got)
	}
	if saved := st.saved(); saved.Snapshot.Index != 2 || len(saved.Log) != 2 {
		t.Fatalf("saved a snapshot up to %d and %d entries, want 2 and 2", saved.Snapshot.Index, len(saved.Log))
	}

	// An older snapshot than what is applied is ignored.
	if r := install(2, snapshotOf(1, 1, `"a"`)); !r.Success || rec.restored() != 1 {
		t.Fatalf("older snapshot: %+v, restored %d times", r, rec.restored())
	}
	// Bad data is refused and changes nothing.
	if r := install(2, Snapshot{Index: 9, Term: 2, Data: json.RawMessage(`"not a list"`)}); r.Success {
		t.Fatalf("bad snapshot accepted: %+v", r)
	}
	if s := n.Status(); s.SnapshotIndex != 2 || s.LastIndex != 4 {
		t.Fatalf("bad snapshot changed the node: %+v", s)
	}

	// A snapshot past the end of the log replaces the whole log.
	if r := install(3, snapshotOf(6, 3, `"a"`, `"b"`, `"x"`, `"y"`)); !r.Success {
		t.Fatalf("snapshot up to 6: %+v", r)
	}
	if s := n.Status(); s.SnapshotIndex != 6 || s.LastIndex != 6 || s.CommitIndex != 6 || s.Term != 3 {
		t.Fatalf("after snapshot up to 6: %+v", s)
	}

	// Entries the snapshot already covers are skipped; new ones are added.
	r := n.HandleAppendEntries(AppendEntriesArgs{
		Term: 3, LeaderID: "L", PrevLogIndex: 4, PrevLogTerm: 2, LeaderCommit: 7,
		Entries: []LogEntry{entry(3, `"x"`), entry(3, `"y"`), entry(3, `"z"`)}, // indexes 5 to 7
	})
	if !r.Success {
		t.Fatalf("entries overlapping the snapshot: %+v", r)
	}
	if s := n.Status(); s.LastIndex != 7 || s.CommitIndex != 7 {
		t.Fatalf("after entries 5 to 7: %+v", s)
	}
	if got, want := rec.list(), []string{`"a"`, `"b"`, `"x"`, `"y"`, `"z"`}; !slices.Equal(got, want) {
		t.Fatalf("state machine holds %v, want %v", got, want)
	}
}

func TestSteppingDownKeepsTheElectionDeadline(t *testing.T) {
	// A candidate asks for votes in a newer term, but its log is behind
	// this node's, which is also a candidate. This node refuses, and keeps
	// its own deadline: it can win, the other cannot, so it must not be
	// made to wait longer.
	n, _, _ := newTestNode(State{Term: 5})
	n.log = []LogEntry{{Term: 5}}
	n.role = Candidate
	deadline := time.Now().Add(20 * time.Millisecond)
	n.electionDeadline = deadline
	if reply := n.HandleRequestVote(RequestVoteArgs{Term: 6, CandidateID: "behind"}); reply.VoteGranted {
		t.Fatal("voted for a candidate whose log is behind")
	}
	if n.role != Follower || n.currentTerm != 6 {
		t.Fatalf("role %v, term %d: want a follower in term 6", n.role, n.currentTerm)
	}
	if !n.electionDeadline.Equal(deadline) {
		t.Fatalf("election deadline moved by %v, want it kept", n.electionDeadline.Sub(deadline))
	}

	// A leader that steps down gets a new deadline in the future: it kept
	// none running while it led.
	n.role = Leader
	n.electionDeadline = time.Now().Add(-time.Hour)
	n.HandleRequestVote(RequestVoteArgs{Term: 7, CandidateID: "behind"})
	if n.role != Follower || !n.electionDeadline.After(time.Now()) {
		t.Fatalf("role %v, deadline %v from now: want a follower with a deadline ahead", n.role, time.Until(n.electionDeadline))
	}
}
