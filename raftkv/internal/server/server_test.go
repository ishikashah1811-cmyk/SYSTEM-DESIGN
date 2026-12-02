package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

func do(h http.Handler, method, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, "/kv/name", strings.NewReader(body)))
	return w
}

func TestPutGetDelete(t *testing.T) {
	h := New(Direct(store.New()))

	if w := do(h, "PUT", `{"value":"ishika"}`); w.Code != http.StatusOK {
		t.Fatalf("put: got %d", w.Code)
	}
	if w := do(h, "GET", ""); !strings.Contains(w.Body.String(), "ishika") {
		t.Fatalf("get: got %s", w.Body.String())
	}
	if w := do(h, "DELETE", ""); !strings.Contains(w.Body.String(), `"deleted":true`) {
		t.Fatalf("delete: got %s", w.Body.String())
	}
	if w := do(h, "GET", ""); w.Code != http.StatusNotFound {
		t.Fatalf("get after delete: got %d", w.Code)
	}
	if w := do(h, "DELETE", ""); !strings.Contains(w.Body.String(), `"deleted":false`) {
		t.Fatalf("second delete: got %s", w.Body.String())
	}
}

func TestPutRejectsBadBody(t *testing.T) {
	h := New(Direct(store.New()))
	for _, body := range []string{``, `not json`, `{}`, `{"value":null}`, `{"value":5}`} {
		if w := do(h, "PUT", body); w.Code != http.StatusBadRequest {
			t.Errorf("PUT %q: got %d, want 400", body, w.Code)
		}
	}
}

// failingBackend fails every write, as when the disk is full.
type failingBackend struct{}

func (failingBackend) Get(string) (string, bool) { return "", false }

func (failingBackend) Propose(context.Context, store.Command) (store.Result, error) {
	return store.Result{}, errors.New("write wal.log: no space left on device")
}

func TestFailedWriteIs500(t *testing.T) {
	h := New(failingBackend{})
	w := do(h, "PUT", `{"value":"x"}`)
	if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "could not save") {
		t.Fatalf("put: got %d %s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "no space") {
		t.Fatal("disk error details leaked to the client")
	}
	if w := do(h, "DELETE", ""); w.Code != http.StatusInternalServerError {
		t.Fatalf("delete: got %d, want 500", w.Code)
	}
}

func TestDurableBackend(t *testing.T) {
	d, err := store.Open(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	h := New(d)
	if w := do(h, "PUT", `{"value":"ishika"}`); w.Code != http.StatusOK {
		t.Fatalf("put: got %d", w.Code)
	}
	if w := do(h, "GET", ""); !strings.Contains(w.Body.String(), "ishika") {
		t.Fatalf("get: got %s", w.Body.String())
	}
}
