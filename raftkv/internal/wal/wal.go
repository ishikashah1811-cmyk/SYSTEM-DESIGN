// Package wal is a write-ahead log: an append-only file of records, each
// fsynced before the write is acknowledged, and replayed on startup.
//
// Raft uses it to persist currentTerm, votedFor and the log before answering
// any RPC (Raft paper, Figure 2). The key-value store is not written here: on
// restart it is rebuilt by re-applying committed log entries.
//
// TODO(Day 2): open a log file in the node's DATA_DIR, append records with
// fsync, and replay them on startup.
package wal
