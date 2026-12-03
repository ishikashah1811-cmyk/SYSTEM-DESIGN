package raft

import "context"

// Transport carries Raft RPCs between nodes. A Node reaches its peers only
// through this interface, so tests can replace the HTTP implementation with
// an in-memory one that drops messages or splits the cluster.
type Transport interface {
	RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, peer string, args InstallSnapshotArgs) (InstallSnapshotReply, error)
}
