package wal

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// open opens the log at path and returns it with the records it replayed.
func open(t *testing.T, path string) (*WAL, []string) {
	t.Helper()
	var got []string
	w, err := Open(path, func(rec json.RawMessage) error {
		got = append(got, string(rec))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return w, got
}

func mustAppend(t *testing.T, w *WAL, rec any) {
	t.Helper()
	if err := w.Append(rec); err != nil {
		t.Fatal(err)
	}
}

func TestRecordsSurviveReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "wal.log") // directory is created
	w, got := open(t, path)
	if len(got) != 0 {
		t.Fatalf("new log replayed %v", got)
	}
	mustAppend(t, w, map[string]int{"n": 1})
	mustAppend(t, w, "two\nlines")
	w.Close()

	w, got = open(t, path)
	defer w.Close()
	if want := []string{`{"n":1}`, `"two\nlines"`}; !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed %q, want %q", got, want)
	}
}

func TestAppendSeveralAtOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, _ := open(t, path)
	if err := w.Append(1, "two", 3); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(); err != nil { // nothing to write
		t.Fatal(err)
	}
	if err := w.Append(4, func() {}); err == nil { // a func is not JSON
		t.Fatal("appended a record that is not JSON")
	}
	w.Close()

	w, got := open(t, path)
	defer w.Close()
	if want := []string{`1`, `"two"`, `3`}; !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed %q, want %q (a failed batch writes nothing)", got, want)
	}
}

func TestRewriteReplacesEverything(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, _ := open(t, path)
	mustAppend(t, w, 1)
	mustAppend(t, w, 2)
	if err := w.Rewrite("a", "b"); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, w, "c") // appends go after the new records
	w.Close()
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("temporary file left behind: %v", err)
	}

	os.WriteFile(path+".tmp", []byte("half a rewrite"), 0o644) // as after a crash
	w, got := open(t, path)
	defer w.Close()
	if want := []string{`"a"`, `"b"`, `"c"`}; !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed %q, want %q", got, want)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("leftover temporary file not removed: %v", err)
	}
}

func TestHalfWrittenRecordIsDropped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	os.WriteFile(path, []byte("{\"a\":1}\n{\"b\":"), 0o644)

	w, got := open(t, path)
	if want := []string{`{"a":1}`}; !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed %q, want %q", got, want)
	}
	mustAppend(t, w, map[string]int{"c": 3})
	w.Close()

	data, _ := os.ReadFile(path)
	if want := "{\"a\":1}\n{\"c\":3}\n"; string(data) != want {
		t.Fatalf("file = %q, want %q", data, want)
	}
}

func TestDamagedRecordStopsOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	os.WriteFile(path, []byte("{\"a\":1}\nnot json\n{\"b\":2}\n"), 0o644)
	if _, err := Open(path, func(json.RawMessage) error { return nil }); err == nil {
		t.Fatal("expected an error for a damaged record")
	}
}

func TestReplayErrorStopsOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	os.WriteFile(path, []byte("{\"a\":1}\n"), 0o644)
	boom := errors.New("boom")
	if _, err := Open(path, func(json.RawMessage) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("got %v, want boom", err)
	}
}
