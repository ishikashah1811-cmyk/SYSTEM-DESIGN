package store

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func put(client string, seq uint64, key, value string) Command {
	return Command{Op: OpPut, Key: key, Value: value, Client: client, Seq: seq}
}

func TestRetryIsNotAppliedAgain(t *testing.T) {
	s := New()
	mustApply(t, s, put("alice", 1, "x", "from alice"))
	mustApply(t, s, put("bob", 1, "x", "from bob"))

	// Alice never heard back, so she retries. Applying it again would
	// overwrite Bob's later write.
	res := mustApply(t, s, put("alice", 1, "x", "from alice"))
	if !res.Duplicate || res.Existed {
		t.Fatalf("retry: got %+v, want the first answer (Existed false) marked Duplicate", res)
	}
	if v, _ := s.Get("x"); v != "from bob" {
		t.Fatalf("x = %q after the retry, want Bob's write to stand", v)
	}

	// Her next write is new, and applied.
	if res := mustApply(t, s, put("alice", 2, "x", "again")); res.Duplicate || !res.Existed {
		t.Fatalf("next write: got %+v", res)
	}
	if v, _ := s.Get("x"); v != "again" {
		t.Fatalf("x = %q, want again", v)
	}
}

func TestRetryGetsTheFirstAnswer(t *testing.T) {
	s := New()
	mustApply(t, s, Command{Op: OpPut, Key: "k", Value: "v"})
	del := Command{Op: OpDelete, Key: "k", Client: "c", Seq: 1}
	if res := mustApply(t, s, del); !res.Existed {
		t.Fatal("delete: key should have existed")
	}
	// Applied again, the delete would find nothing and say so. The retry
	// must hear what the first copy did.
	if res := mustApply(t, s, del); !res.Existed || !res.Duplicate {
		t.Fatalf("retried delete: got %+v, want Existed and Duplicate", res)
	}
}

func TestStaleWriteIsRefused(t *testing.T) {
	s := New()
	mustApply(t, s, put("c", 1, "k", "one"))
	mustApply(t, s, put("c", 2, "k", "two"))

	_, err := s.Apply(put("c", 1, "k", "one"))
	if !errors.Is(err, ErrStaleRequest) {
		t.Fatalf("write 1 after write 2: got %v, want ErrStaleRequest", err)
	}
	if v, _ := s.Get("k"); v != "two" {
		t.Fatalf("k = %q, want two", v)
	}
	// Numbers may skip, as when a client gave up on a write.
	if res := mustApply(t, s, put("c", 5, "k", "five")); res.Duplicate {
		t.Fatal("write 5 is new")
	}
}

func TestWritesWithoutClientAreAlwaysApplied(t *testing.T) {
	s := New()
	mustApply(t, s, put("c", 1, "k", "v"))
	for range 2 {
		if res := mustApply(t, s, Command{Op: OpDelete, Key: "k"}); res.Duplicate {
			t.Fatal("a write without a client ID is never a duplicate")
		}
	}
	if len(s.sessions) != 1 {
		t.Fatalf("%d sessions, want 1: writes without a client ID are not remembered", len(s.sessions))
	}
}

func TestValidateSession(t *testing.T) {
	long := string(bytes.Repeat([]byte("x"), MaxClientLen+1))
	for _, cmd := range []Command{
		{Op: OpPut, Key: "k", Client: "c"},          // no sequence number
		{Op: OpPut, Key: "k", Seq: 1},               // no client
		{Op: OpPut, Key: "k", Client: long, Seq: 1}, // client ID too long
	} {
		if err := cmd.Validate(); err == nil {
			t.Errorf("Validate(%+v) passed", cmd)
		}
	}
}

func TestLeastRecentClientIsForgotten(t *testing.T) {
	s := New()
	s.maxSessions = 2
	mustApply(t, s, put("a", 1, "k", "a1"))
	mustApply(t, s, put("b", 1, "k", "b1"))
	mustApply(t, s, put("a", 1, "k", "a1")) // a retry still counts as use: b is now the oldest
	mustApply(t, s, put("c", 1, "k", "c1")) // one too many: b is forgotten

	if res := mustApply(t, s, put("a", 1, "k", "a1")); !res.Duplicate {
		t.Fatal("a should still be remembered")
	}
	if res := mustApply(t, s, put("b", 1, "k", "b1")); res.Duplicate {
		t.Fatal("b should have been forgotten, and its write applied as new")
	}
	if len(s.sessions) != 2 {
		t.Fatalf("%d sessions, want at most 2", len(s.sessions))
	}
}

func TestSnapshotKeepsSessions(t *testing.T) {
	s := New()
	mustApply(t, s, put("c", 3, "k", "v"))
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	other := New()
	if err := other.Restore(snap); err != nil {
		t.Fatal(err)
	}
	// A node restored from the snapshot still knows write 3 was applied.
	if res := mustApply(t, other, put("c", 3, "k", "v")); !res.Duplicate {
		t.Fatal("retry after a restore was applied again")
	}
	if _, err := other.Apply(put("c", 2, "k", "old")); !errors.Is(err, ErrStaleRequest) {
		t.Fatalf("stale write after a restore: got %v", err)
	}
}

func TestRestoreOldSnapshots(t *testing.T) {
	// Snapshots from before client sessions were a plain object of keys
	// and values. Keys that look like the new format's fields must still
	// read as plain keys.
	for old, want := range map[string]map[string]string{
		`{"name":"ishika"}`: {"name": "ishika"},
		`{"version":"2","data":"d","sessions":"s","clock":"c"}`: {"version": "2", "data": "d", "sessions": "s", "clock": "c"},
		`{}`:   {},
		`null`: {},
	} {
		s := New()
		if err := s.Restore([]byte(old)); err != nil {
			t.Fatalf("Restore(%s): %v", old, err)
		}
		// And the same data survives a snapshot in the new format.
		snap, _ := s.Snapshot()
		again := New()
		if err := again.Restore(snap); err != nil {
			t.Fatalf("Restore of the new snapshot of %s: %v", old, err)
		}
		if len(again.data) != len(want) {
			t.Fatalf("restoring %s gave %v, want %v", old, again.data, want)
		}
		for k, v := range want {
			if got, _ := again.Get(k); got != v {
				t.Fatalf("restoring %s: %s = %q, want %q", old, k, got, v)
			}
		}
	}
}

func TestSessionsAreDeterministic(t *testing.T) {
	// Two nodes applying the same commands in the same order must end up
	// with identical snapshots, including which clients they forgot.
	cmds := []Command{}
	for i := range 50 {
		client := fmt.Sprintf("c%d", i%7)
		cmds = append(cmds, put(client, uint64(i/7+1), fmt.Sprintf("k%d", i%5), fmt.Sprint(i)))
		if i%4 == 0 {
			cmds = append(cmds, cmds[len(cmds)-1]) // a retry
		}
	}
	var snaps [][]byte
	for range 2 {
		s := New()
		s.maxSessions = 3
		for _, cmd := range cmds {
			s.Apply(cmd)
		}
		snap, err := s.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		snaps = append(snaps, snap)
	}
	if !bytes.Equal(snaps[0], snaps[1]) {
		t.Fatalf("snapshots differ:\n%s\n%s", snaps[0], snaps[1])
	}
}
