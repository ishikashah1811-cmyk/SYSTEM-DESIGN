// Package wal is a write-ahead log: an append-only file of JSON records, one
// per line. Append returns only once its records are flushed to disk
// (fsync), and Open replays every saved record. Rewrite replaces the whole
// file at once, which is how a log that has grown too long is cut down.
//
// The Raft node keeps its current term, its vote, its latest snapshot and
// its log entries here (raft.FileStorage).
package wal

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
)

// WAL is an open log file. It is safe for concurrent use.
type WAL struct {
	mu     sync.Mutex
	path   string
	file   *os.File
	failed error // set after a failed write; no more writes are accepted
}

// Open opens the log at path, creating it and its directory if needed, and
// calls replay with every saved record, oldest first. A half-written last
// record, left by a crash in the middle of a write, is dropped. A damaged
// complete record is an error, because nothing after it can be trusted.
func Open(path string, replay func(rec json.RawMessage) error) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	os.Remove(path + ".tmp") // left by a crash during Rewrite: the log itself is intact
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := load(f, replay); err != nil {
		f.Close()
		return nil, fmt.Errorf("wal %s: %w", path, err)
	}
	return &WAL{path: path, file: f}, nil
}

func load(f *os.File, replay func(json.RawMessage) error) error {
	reader := bufio.NewReader(f)
	var good int64 // bytes that hold complete records
	for {
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			break // a line without '\n' is a half-finished write
		}
		if err != nil {
			return err
		}
		rec := line[:len(line)-1]
		if !json.Valid(rec) {
			return fmt.Errorf("corrupt record at byte %d", good)
		}
		if err := replay(rec); err != nil {
			return fmt.Errorf("replaying record at byte %d: %w", good, err)
		}
		good += int64(len(line))
	}
	// Cut off any half-finished write and continue from there.
	if err := f.Truncate(good); err != nil {
		return err
	}
	_, err := f.Seek(good, io.SeekStart)
	return err
}

// Append saves each record as one line of JSON and returns once they are
// all on disk, with one fsync for the whole batch. After a failed write the
// log refuses further appends, since the file may now end in a partial
// record; restarting drops that record and recovers.
func (w *WAL) Append(recs ...any) error {
	buf, err := encode(recs)
	if err != nil {
		return err
	}
	if len(buf) == 0 {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failed != nil {
		return w.failed
	}
	_, err = w.file.Write(buf)
	if err == nil {
		err = w.file.Sync()
	}
	if err != nil {
		w.failed = fmt.Errorf("log unusable, restart the server: %w", err)
		return w.failed
	}
	return nil
}

// Rewrite replaces every record in the log with recs. After a crash the
// file holds either all the old records or all the new ones, never a mix:
// the new records go to a temporary file, which is flushed to disk and
// then renamed over the log.
func (w *WAL) Rewrite(recs ...any) error {
	buf, err := encode(recs)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failed != nil {
		return w.failed
	}
	if err := w.rewrite(buf); err != nil {
		w.failed = fmt.Errorf("log unusable, restart the server: %w", err)
		return w.failed
	}
	return nil
}

func (w *WAL) rewrite(buf []byte) error {
	tmp := w.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(buf)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	// Windows cannot rename over a file that is open, so close the log
	// first and open the new one after.
	if err := w.file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, w.path); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(w.path)); err != nil {
		return err
	}
	if w.file, err = os.OpenFile(w.path, os.O_RDWR, 0); err != nil {
		return err
	}
	_, err = w.file.Seek(0, io.SeekEnd)
	return err
}

// syncDir flushes a directory to disk, so that a rename in it survives a
// crash. Windows cannot open a directory to do this, and does not need to.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// encode turns recs into lines of JSON.
func encode(recs []any) ([]byte, error) {
	var buf []byte
	for _, rec := range recs {
		line, err := json.Marshal(rec) // never contains a raw '\n'
		if err != nil {
			return nil, err
		}
		buf = append(append(buf, line...), '\n')
	}
	return buf, nil
}

// Close closes the log file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
