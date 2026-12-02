package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func openDurable(t *testing.T, path string) *Durable {
	t.Helper()
	d, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func propose(t *testing.T, d *Durable, cmd Command) Result {
	t.Helper()
	res, err := d.Propose(context.Background(), cmd)
	if err != nil {
		t.Fatalf("Propose(%+v): %v", cmd, err)
	}
	return res
}

func TestDataSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	d := openDurable(t, path)
	propose(t, d, Command{Op: OpPut, Key: "a", Value: "1"})
	propose(t, d, Command{Op: OpPut, Key: "a", Value: "2"})
	propose(t, d, Command{Op: OpPut, Key: "b", Value: "3"})
	propose(t, d, Command{Op: OpDelete, Key: "b"})
	d.Close()

	d = openDurable(t, path)
	defer d.Close()
	if v, _ := d.Get("a"); v != "2" {
		t.Fatalf("a = %q, want 2", v)
	}
	if _, ok := d.Get("b"); ok {
		t.Fatal("b should stay deleted")
	}
}

func TestHalfWrittenRecordIsDropped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	os.WriteFile(path, []byte("{\"op\":\"put\",\"key\":\"a\",\"value\":\"1\"}\n{\"op\":\"pu"), 0o644)

	d := openDurable(t, path)
	propose(t, d, Command{Op: OpPut, Key: "b", Value: "2"})
	d.Close()

	d = openDurable(t, path)
	defer d.Close()
	for key, want := range map[string]string{"a": "1", "b": "2"} {
		if v, _ := d.Get(key); v != want {
			t.Fatalf("%s = %q, want %q", key, v, want)
		}
	}
}

func TestOnlyRealChangesAreSaved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	d := openDurable(t, path)
	if _, err := d.Propose(context.Background(), Command{Op: "append", Key: "k"}); err == nil {
		t.Fatal("expected an error for an unknown op")
	}
	if res := propose(t, d, Command{Op: OpDelete, Key: "missing"}); res.Existed {
		t.Fatal("deleting a missing key reported Existed")
	}
	d.Close()

	if info, _ := os.Stat(path); info.Size() != 0 {
		t.Fatalf("log has %d bytes, want 0", info.Size())
	}
	openDurable(t, path).Close() // and the log still opens
}
