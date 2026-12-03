package store

import "fmt"

// Operations a Command can perform.
const (
	OpPut    = "put"
	OpDelete = "delete"
)

// Command is a single write. Commands are what gets saved and replicated:
// the server builds them, the log stores them as JSON without looking
// inside, and every node applies them to its Store in log order.
type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// Result is the outcome of applying a Command.
type Result struct {
	// Existed reports whether the key was present before the command ran.
	Existed bool
}

// Validate reports whether the store can apply c. Commands are checked before
// they are logged, since a logged command can never be taken back.
func (c Command) Validate() error {
	switch c.Op {
	case OpPut, OpDelete:
		return nil
	}
	return fmt.Errorf("store: unknown op %q", c.Op)
}

// Apply runs cmd against the store. It must stay deterministic: nodes that
// apply the same commands in the same order must end up in the same state.
func (s *Store) Apply(cmd Command) (Result, error) {
	if err := cmd.Validate(); err != nil {
		return Result{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, existed := s.data[cmd.Key]
	switch cmd.Op {
	case OpPut:
		s.data[cmd.Key] = cmd.Value
	case OpDelete:
		delete(s.data, cmd.Key)
	}
	return Result{Existed: existed}, nil
}
