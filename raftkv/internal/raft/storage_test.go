package raft

import (
	"os"
	"path/filepath"
	"slices"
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
