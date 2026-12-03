package store

import "testing"

func mustApply(t *testing.T, s *Store, cmd Command) Result {
	t.Helper()
	res, err := s.Apply(cmd)
	if err != nil {
		t.Fatalf("Apply(%+v): %v", cmd, err)
	}
	return res
}

func TestApplyPutAndDelete(t *testing.T) {
	s := New()

	if res := mustApply(t, s, Command{Op: OpPut, Key: "k", Value: "v1"}); res.Existed {
		t.Fatal("first put: key should not have existed")
	}
	if res := mustApply(t, s, Command{Op: OpPut, Key: "k", Value: "v2"}); !res.Existed {
		t.Fatal("second put: key should have existed")
	}
	if v, ok := s.Get("k"); !ok || v != "v2" {
		t.Fatalf("Get after put = %q, %v; want v2, true", v, ok)
	}

	if res := mustApply(t, s, Command{Op: OpDelete, Key: "k"}); !res.Existed {
		t.Fatal("delete: key should have existed")
	}
	if _, ok := s.Get("k"); ok {
		t.Fatal("key still present after delete")
	}
	if res := mustApply(t, s, Command{Op: OpDelete, Key: "k"}); res.Existed {
		t.Fatal("second delete: key should not have existed")
	}
}

func TestApplyRejectsUnknownOp(t *testing.T) {
	s := New()
	if _, err := s.Apply(Command{Op: "append", Key: "k", Value: "v"}); err == nil {
		t.Fatal("expected an error for an unknown op")
	}
	if _, ok := s.Get("k"); ok {
		t.Fatal("unknown op must not change the store")
	}
}

func TestSnapshotAndRestore(t *testing.T) {
	s := New()
	mustApply(t, s, Command{Op: OpPut, Key: "a", Value: "1"})
	mustApply(t, s, Command{Op: OpPut, Key: "b", Value: "2"})
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	mustApply(t, s, Command{Op: OpPut, Key: "c", Value: "3"}) // after the snapshot

	other := New()
	mustApply(t, other, Command{Op: OpPut, Key: "old", Value: "x"})
	if err := other.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if v, ok := other.Get("b"); !ok || v != "2" {
		t.Fatalf("restored b = %q, %v", v, ok)
	}
	for _, key := range []string{"c", "old"} {
		if _, ok := other.Get(key); ok {
			t.Fatalf("%s should not be in the restored store", key)
		}
	}
	if err := other.Restore([]byte("not json")); err == nil {
		t.Fatal("restored from bad data")
	}
	if v, ok := other.Get("a"); !ok || v != "1" {
		t.Fatal("a failed restore changed the store")
	}
}
