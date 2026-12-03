package raft

import (
	"path/filepath"
	"testing"
)

func TestFileStorageKeepsLastState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.log")
	f, saved, err := OpenFileStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	if saved != (State{}) {
		t.Fatalf("new file: %+v", saved)
	}
	for _, s := range []State{{Term: 1, VotedFor: "a"}, {Term: 2}} {
		if err := f.Save(s); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()

	f, saved, err = OpenFileStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if want := (State{Term: 2}); saved != want {
		t.Fatalf("after reopen: %+v, want %+v", saved, want)
	}
}
