package raft

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestFileStorageKeepsLastState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.log")
	f, saved, err := OpenFileStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Term != 0 || saved.VotedFor != "" || len(saved.Log) != 0 {
		t.Fatalf("new file: %+v", saved)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(f.SaveTermAndVote(1, "a"))
	must(f.SaveEntries(1, []LogEntry{entry(1, `"x"`), entry(1, `"y"`), entry(1, `"z"`)}))
	must(f.SaveTermAndVote(2, ""))
	must(f.SaveEntries(3, []LogEntry{entry(2, `"w"`)})) // replaces "z"
	must(f.SaveEntries(2, nil))                         // nothing to save
	f.Close()

	f, saved, err = OpenFileStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	want := []LogEntry{entry(1, `"x"`), entry(1, `"y"`), entry(2, `"w"`)}
	if saved.Term != 2 || saved.VotedFor != "" || !slices.EqualFunc(saved.Log, want, sameEntry) {
		t.Fatalf("after reopen: %+v, want term 2, no vote, log %v", saved, want)
	}
}

func TestFileStorageReadsOldFiles(t *testing.T) {
	// raft.log as written before the log was saved: terms and votes only.
	path := filepath.Join(t.TempDir(), "raft.log")
	old := `{"term":1,"votedFor":"node2"}` + "\n" + `{"term":3,"votedFor":""}` + "\n"
	if err := os.WriteFile(path, []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	f, saved, err := OpenFileStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if saved.Term != 3 || saved.VotedFor != "" || len(saved.Log) != 0 {
		t.Fatalf("got %+v, want term 3 with an empty log", saved)
	}
}

func TestFileStorageRejectsGap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.log")
	bad := `{"index":2,"entry":{"term":1,"command":"x"}}` + "\n" // no entry 1
	if err := os.WriteFile(path, []byte(bad), 0o644); err != nil {
		t.Fatal(err)
	}
	if f, _, err := OpenFileStorage(path); err == nil {
		f.Close()
		t.Fatal("opened a log with a missing entry")
	}
}

func TestFileStorageSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.log")
	f, _, err := OpenFileStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(f.SaveTermAndVote(2, "b"))
	must(f.SaveEntries(1, []LogEntry{entry(1, `"x"`), entry(1, `"y"`), entry(2, `"z"`)}))
	// A snapshot up to index 2 replaces entries 1 and 2.
	snap := snapshotOf(2, 1, `"x"`, `"y"`)
	must(f.SaveAll(State{Term: 2, VotedFor: "b", Snapshot: snap, Log: []LogEntry{entry(2, `"z"`)}}))
	must(f.SaveEntries(4, []LogEntry{entry(2, `"w"`)})) // indexes keep counting
	f.Close()

	data, _ := os.ReadFile(path)
	if lines := strings.Count(string(data), "\n"); lines != 4 {
		t.Fatalf("file has %d lines, want 4 (term, snapshot, entries 3 and 4):\n%s", lines, data)
	}
	f, saved, err := OpenFileStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	want := []LogEntry{entry(2, `"z"`), entry(2, `"w"`)}
	if saved.Term != 2 || saved.VotedFor != "b" || saved.Snapshot.Index != 2 || saved.Snapshot.Term != 1 ||
		string(saved.Snapshot.Data) != string(snap.Data) || !slices.EqualFunc(saved.Log, want, sameEntry) {
		t.Fatalf("after reopen: %+v", saved)
	}
	if err := f.SaveEntries(2, []LogEntry{entry(2, `"v"`)}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if f, _, err := OpenFileStorage(path); err == nil { // entry 2 is inside the snapshot
		f.Close()
		t.Fatal("opened a log with an entry inside its snapshot")
	}
}
