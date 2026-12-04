// Package app runs one raftkv node: the Raft node, its copy of the
// key-value store, and the HTTP server in front of them.
package app

import (
	"log"
	"net"
	"net/http"
	"path/filepath"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/config"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/raft"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/server"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

// Run starts the node that cfg describes and serves its HTTP API until the
// server fails, such as when its port is taken. It always returns an
// error.
func Run(cfg config.Config) error {
	// The Raft node keeps its term, vote, latest snapshot and log in
	// raft.log, answers RequestVote, AppendEntries and InstallSnapshot under
	// /raft/, and sends its own over HTTP. A vote or heartbeat slower than
	// an election timeout is too late to be useful, so that is their
	// timeout.
	raftStorage, saved, err := raft.OpenFileStorage(filepath.Join(cfg.DataDir, "raft.log"))
	if err != nil {
		return err
	}

	// Raft reaches the other nodes by URL. The HTTP API also needs to know
	// which URL belongs to which node, to pass writes on to the leader.
	peerURLs := map[string]string{}
	var raftPeers []string
	for _, p := range cfg.Peers {
		peerURLs[p.ID] = p.URL
		raftPeers = append(raftPeers, p.URL)
	}

	// Every node keeps its own copy of the store in memory. Writes go to the
	// leader (a follower passes them on), which replicates them through the
	// Raft log; each node applies a write to its copy once it is committed.
	// Every SNAPSHOT_THRESHOLD writes, the node saves a snapshot of the
	// store and drops the log entries before it. After a restart the store
	// is rebuilt from the snapshot and the entries after it.
	kv := store.New()
	node, err := raft.NewNode(raft.Config{
		ID:                 cfg.NodeID,
		Peers:              raftPeers,
		HeartbeatInterval:  cfg.HeartbeatInterval,
		ElectionTimeoutMin: cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: cfg.ElectionTimeoutMax,
		SnapshotThreshold:  cfg.SnapshotThreshold,
	}, raft.NewHTTPTransport(cfg.ElectionTimeoutMin), raftStorage, saved, server.StateMachine(kv))
	if err != nil {
		raftStorage.Close()
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("/kv/", server.New(server.Replicated(kv, node), peerURLs))
	mux.Handle("/raft/", raft.NewHandler(node))
	mux.Handle("GET /raft/status", raft.StatusHandler(node))

	srv := &http.Server{
		Addr:              net.JoinHostPort(cfg.Host, cfg.Port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("%s listening on %s, data in %s, peers %v", cfg.NodeID, srv.Addr, cfg.DataDir, cfg.Peers)
	node.Start()
	err = srv.ListenAndServe()
	node.Stop()
	raftStorage.Close()
	return err
}
