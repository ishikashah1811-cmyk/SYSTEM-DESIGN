package store

import (
	"errors"
	"fmt"
)

// Operations a Command can perform.
const (
	OpPut    = "put"
	OpDelete = "delete"
)

// MaxClientLen is the longest client ID a Command may carry, in bytes.
const MaxClientLen = 128

// ErrStaleRequest is the error for a write that is older than the latest
// write the store has applied from the same client. It is not applied: the
// client has moved on, so this must be a late copy of an earlier request.
var ErrStaleRequest = errors.New("store: a later write from this client was already applied")

// Command is a single write. Commands are what gets saved and replicated:
// the server builds them, the log stores them as JSON without looking
// inside, and every node applies them to its Store in log order.
type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`

	// Client and Seq, when set, say which write this is: a client numbers
	// its writes 1, 2, 3 and so on, and sends a retry with the same number.
	// The store remembers each client's latest write and its answer, so a
	// retry of a write it already applied gets that answer again and is not
	// applied twice. Both are empty for a write that is never retried.
	Client string `json:"client,omitempty"`
	Seq    uint64 `json:"seq,omitempty"`
}

// Result is the outcome of applying a Command.
type Result struct {
	// Existed reports whether the key was present before the command ran.
	Existed bool
	// Duplicate reports that the command was a retry of a write already
	// applied. It was not applied again, and Existed is the answer the
	// first copy got.
	Duplicate bool
}

// Validate reports whether the store can apply c. Commands are checked before
// they are logged, since a logged command can never be taken back.
func (c Command) Validate() error {
	switch c.Op {
	case OpPut, OpDelete:
	default:
		return fmt.Errorf("store: unknown op %q", c.Op)
	}
	switch {
	case c.Client == "" && c.Seq != 0:
		return errors.New("store: a write with a sequence number needs a client ID")
	case c.Client != "" && c.Seq == 0:
		return errors.New("store: a write with a client ID needs a sequence number, starting at 1")
	case len(c.Client) > MaxClientLen:
		return fmt.Errorf("store: client ID longer than %d bytes", MaxClientLen)
	}
	return nil
}

// Apply runs cmd against the store. It must stay deterministic: nodes that
// apply the same commands in the same order must end up in the same state.
func (s *Store) Apply(cmd Command) (Result, error) {
	if err := cmd.Validate(); err != nil {
		return Result{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess, ok := s.sessions[cmd.Client]; ok {
		switch {
		case cmd.Seq == sess.Seq: // a retry: answer it as before
			s.clock++
			sess.Used = s.clock
			return Result{Existed: sess.Existed, Duplicate: true}, nil
		case cmd.Seq < sess.Seq:
			return Result{}, fmt.Errorf("%w: write %d is older than %d", ErrStaleRequest, cmd.Seq, sess.Seq)
		}
	}
	_, existed := s.data[cmd.Key]
	switch cmd.Op {
	case OpPut:
		s.data[cmd.Key] = cmd.Value
	case OpDelete:
		delete(s.data, cmd.Key)
	}
	if cmd.Client != "" {
		s.remember(cmd.Client, cmd.Seq, existed)
	}
	return Result{Existed: existed}, nil
}
