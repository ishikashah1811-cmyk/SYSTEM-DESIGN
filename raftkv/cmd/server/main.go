package main

import (
	"log"
	"net/http"
	"path/filepath"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/config"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/raft"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/server"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	// The Raft node keeps its term, vote and log in raft.log, answers
	// RequestVote and AppendEntries under /raft/, and sends its own over
	// HTTP. A reply slower than an election timeout is too late to be
	// useful, so that is the RPC timeout.
	raftStorage, saved, err := raft.OpenFileStorage(filepath.Join(cfg.DataDir, "raft.log"))
	if err != nil {
		log.Fatal(err)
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
	// The store is not saved to disk: after a restart it is rebuilt from the
	// log.
	kv := store.New()
	node := raft.NewNode(raft.Config{
		ID:                 cfg.NodeID,
		Peers:              raftPeers,
		HeartbeatInterval:  cfg.HeartbeatInterval,
		ElectionTimeoutMin: cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: cfg.ElectionTimeoutMax,
	}, raft.NewHTTPTransport(cfg.ElectionTimeoutMin), raftStorage, saved, server.ApplyTo(kv))

	mux := http.NewServeMux()
	mux.Handle("/kv/", server.New(server.Replicated(kv, node), peerURLs))
	mux.Handle("/raft/", raft.NewHandler(node))
	mux.Handle("GET /raft/status", raft.StatusHandler(node))

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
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
	log.Fatal(err)
}
