package raft

import (
	"context"
	"errors"
	"net/http"
)

var errNotImplemented = errors.New("raft: not implemented yet")

// HTTPTransport sends RPCs as JSON POSTs to peer+"/raft/request-vote" and
// peer+"/raft/append-entries", where peer is a base URL such as
// "http://node2:3000".
//
// TODO(Day 3): implement both methods, and add the server side: a handler
// mounted under /raft/ that decodes the args, calls Node.HandleRequestVote or
// Node.HandleAppendEntries, and encodes the reply.
type HTTPTransport struct {
	Client *http.Client
}

var _ Transport = (*HTTPTransport)(nil)

func (t *HTTPTransport) RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, errNotImplemented
}

func (t *HTTPTransport) AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{}, errNotImplemented
}
