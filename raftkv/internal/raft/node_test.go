package raft

import "testing"

// newTestNode returns an unstarted node with no peers, for calling its
// handlers directly.
func newTestNode(saved State) (*Node, *memStorage) {
	st := &memStorage{state: saved}
	cfg := testTiming
	cfg.ID = "me"
	return NewNode(cfg, nil, st, saved), st
}

func TestRequestVoteRules(t *testing.T) {
	n, st := newTestNode(State{Term: 2})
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
	if want := (State{Term: 3, VotedFor: "b"}); st.saved() != want {
		t.Fatalf("saved %+v, want %+v", st.saved(), want)
	}
}

func TestVoteOnlyForUpToDateLog(t *testing.T) {
	n, _ := newTestNode(State{Term: 5})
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
	n, _ := newTestNode(State{Term: 2})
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

	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 3, LeaderID: "M", PrevLogIndex: 1, PrevLogTerm: 1}); r.Success || r.Term != 3 {
		t.Fatalf("missing previous entry: %+v", r)
	}
	if s := n.Status(); s.Term != 3 || s.Leader != "M" {
		t.Fatalf("should follow the newer leader: %+v", s)
	}
	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 3, LeaderID: "M", PrevLogIndex: -1}); r.Success {
		t.Fatalf("negative index accepted: %+v", r)
	}
}

func TestVoteSurvivesRestart(t *testing.T) {
	n, st := newTestNode(State{})
	if r := n.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: "a"}); !r.VoteGranted {
		t.Fatalf("first vote refused: %+v", r)
	}
	restarted := NewNode(n.cfg, nil, st, st.saved())
	if r := restarted.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: "b"}); r.VoteGranted {
		t.Fatal("voted twice in term 5 after a restart")
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	n, _ := newTestNode(State{})
	n.Start()
	defer n.Stop()
	waitForLeader(t, n)
}
