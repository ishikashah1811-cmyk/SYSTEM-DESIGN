// Package client is a Go client for a raftkv cluster.
//
// A Client sends each request to one node. If that node cannot answer
// (it is down, cut off, or there is no leader right now: no answer, or 502,
// 503 or 504), the Client tries
// the next node, waiting a little longer each time, until a node answers or
// the context ends. Any node will do: a follower passes requests on to the
// leader.
//
// Writes are safe to retry. Each Client has a random ID and numbers its
// writes 1, 2, 3 and so on, and sends a retry with the same number. If the
// cluster had already applied that write (only the answer was lost), it
// sends back the first answer instead of applying the write twice.
//
// A Client is safe for concurrent use, but it sends one write at a time:
// the cluster remembers only each client's latest write. For writes in
// parallel, use one Client per goroutine.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// The headers that name a write. They match the server's.
const (
	clientHeader = "Raftkv-Client"
	seqHeader    = "Raftkv-Seq"
)

// ErrUnconfirmed is the error for a write that no node confirmed before
// the context ended. It may or may not have been saved.
var ErrUnconfirmed = errors.New("client: write not confirmed: it may or may not have been saved")

// StatusError is the error for a request the cluster answered but refused,
// such as a bad request (400) or a write older than this client's latest
// one (409).
type StatusError struct {
	Status  int
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("client: %d %s: %s", e.Status, http.StatusText(e.Status), e.Message)
}

// Client talks to a raftkv cluster.
type Client struct {
	// AttemptTimeout limits one try on one node. Defaults to 2s.
	AttemptTimeout time.Duration
	// RetryFor limits how long a request keeps trying when its context
	// has no deadline. Defaults to 10s.
	RetryFor time.Duration

	nodes []string
	id    string
	http  *http.Client
	next  atomic.Uint64 // which node to try first, as an index into nodes

	writeMu sync.Mutex // held for each write, so there is one at a time
	seq     uint64     // the number of the latest write

	retries, duplicates atomic.Int64
}

// New returns a Client for the cluster whose nodes have the given base
// URLs, such as "http://localhost:3001".
func New(nodes ...string) *Client {
	if len(nodes) == 0 {
		panic("client: no nodes")
	}
	b := make([]byte, 16)
	rand.Read(b)
	return &Client{
		nodes: append([]string(nil), nodes...),
		id:    hex.EncodeToString(b),
		http:  &http.Client{Transport: transport},
	}
}

// transport is shared by every Client, so that many Clients, such as one
// per goroutine, reuse the same connections. Go's default keeps only 2 idle
// connections per node: with more requests at once, it opens a new
// connection for most of them and closes it afterwards, which is slow and
// can use up the machine's ports.
var transport = func() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = 0 // no limit in total, only per node
	t.MaxIdleConnsPerHost = 256
	return t
}()

// ID returns the ID the Client sends with its writes.
func (c *Client) ID() string { return c.id }

// Stats counts what happened to a Client's requests so far.
type Stats struct {
	// Retries counts tries after the first, over all requests.
	Retries int64
	// Duplicates counts writes whose retry found the write already
	// applied: without the write's number, it would have been applied
	// twice.
	Duplicates int64
}

func (c *Client) Stats() Stats {
	return Stats{Retries: c.retries.Load(), Duplicates: c.duplicates.Load()}
}

// Get returns the latest value of key, and false if the key does not exist.
func (c *Client) Get(ctx context.Context, key string) (string, bool, error) {
	status, body, err := c.send(ctx, http.MethodGet, key, nil, 0)
	if err != nil {
		return "", false, fmt.Errorf("client: no node answered: %w", err)
	}
	switch status {
	case http.StatusOK:
		var resp struct{ Value string }
		if err := json.Unmarshal(body, &resp); err != nil {
			return "", false, fmt.Errorf("client: bad answer %q: %w", body, err)
		}
		return resp.Value, true, nil
	case http.StatusNotFound:
		return "", false, nil
	}
	return "", false, statusError(status, body)
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	body, err := json.Marshal(map[string]string{"value": value})
	if err != nil {
		return err
	}
	_, err = c.write(ctx, http.MethodPut, key, body)
	return err
}

// Delete removes key, and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (existed bool, err error) {
	body, err := c.write(ctx, http.MethodDelete, key, nil)
	if err != nil {
		return false, err
	}
	var resp struct{ Deleted bool }
	if err := json.Unmarshal(body, &resp); err != nil {
		return false, fmt.Errorf("client: bad answer %q: %w", body, err)
	}
	return resp.Deleted, nil
}

// write sends one write under the next number, retrying until a node
// confirms it, and returns the body of the answer.
func (c *Client) write(ctx context.Context, method, key string, body []byte) ([]byte, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.seq++ // a new number even if the last write was never confirmed
	status, resp, err := c.send(ctx, method, key, body, c.seq)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnconfirmed, err)
	}
	if status != http.StatusOK {
		return nil, statusError(status, resp)
	}
	var dup struct{ Duplicate bool }
	if json.Unmarshal(resp, &dup) == nil && dup.Duplicate {
		c.duplicates.Add(1)
	}
	return resp, nil
}

// send makes one request, trying node after node until one gives an answer
// that is not worth retrying, or ctx ends. A write is sent as number seq of
// this client; a read has seq 0.
func (c *Client) send(ctx context.Context, method, key string, body []byte, seq uint64) (int, []byte, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, or(c.RetryFor, 10*time.Second))
		defer cancel()
	}
	wait := 10 * time.Millisecond
	for {
		i := c.next.Load()
		node := c.nodes[i%uint64(len(c.nodes))]
		status, resp, err := c.try(ctx, node, method, key, body, seq)
		if err == nil && !retryable(status) {
			return status, resp, nil
		}
		if err == nil {
			err = fmt.Errorf("%s: %s", node, message(resp))
		}
		c.next.CompareAndSwap(i, i+1) // this node could not help: start with the next one
		select {
		case <-ctx.Done():
			return 0, nil, err
		case <-time.After(wait):
		}
		c.retries.Add(1)
		wait = min(2*wait, 500*time.Millisecond)
	}
}

// try sends the request to one node.
func (c *Client) try(ctx context.Context, node, method, key string, body []byte, seq uint64) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, or(c.AttemptTimeout, 2*time.Second))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, node+"/kv/"+url.PathEscape(key), bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if seq != 0 {
		req.Header.Set(clientHeader, c.id)
		req.Header.Set(seqHeader, strconv.FormatUint(seq, 10))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, b, nil
}

// retryable reports whether an answer with this status may go better on
// another try: 503 means the node has no leader, or could not get the
// request committed in time; 502 and 504 come from a proxy between nodes
// that could not reach the next one.
func retryable(status int) bool {
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func statusError(status int, body []byte) error {
	return &StatusError{Status: status, Message: message(body)}
}

// message returns the "error" field of an answer, or the whole answer.
func message(body []byte) string {
	var resp struct{ Error string }
	if json.Unmarshal(body, &resp) == nil && resp.Error != "" {
		return resp.Error
	}
	return string(bytes.TrimSpace(body))
}

func or(d, fallback time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return fallback
}
