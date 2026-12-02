package store

import "fmt"

// Operations a Command can perform.
const (
	OpPut    = "put"
	OpDelete = "delete"
)

// Command is a single write. Commands are what gets replicated: the server
// builds them, Raft stores and ships them as opaque JSON without looking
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

// Apply runs cmd against the store. It must stay deterministic: nodes that
// apply the same commands in the same order must end up in the same state.
func (s *Store) Apply(cmd Command) (Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, existed := s.data[cmd.Key]
	switch cmd.Op {
	case OpPut:
		s.data[cmd.Key] = cmd.Value
	case OpDelete:
		delete(s.data, cmd.Key)
	default:
		return Result{}, fmt.Errorf("store: unknown op %q", cmd.Op)
	}
	return Result{Existed: existed}, nil
}
