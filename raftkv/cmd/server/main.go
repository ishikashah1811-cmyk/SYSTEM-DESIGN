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

	// Writes are saved to the write-ahead log, then applied to the in-memory
	// store, and the log is replayed on restart. Once replication is in place,
	// the Raft node takes over the log and becomes the backend.
	backend, err := store.Open(filepath.Join(cfg.DataDir, "wal.log"))
	if err != nil {
		log.Fatal(err)
	}

	// The Raft node answers RequestVote and AppendEntries from its peers under
	// /raft/, and sends its own to them over HTTP. A reply slower than an
	// election timeout is too late to be useful, so that is the RPC timeout.
	node := raft.NewNode(raft.Config{
		ID:                 cfg.NodeID,
		Peers:              cfg.Peers,
		HeartbeatInterval:  cfg.HeartbeatInterval,
		ElectionTimeoutMin: cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: cfg.ElectionTimeoutMax,
	}, raft.NewHTTPTransport(cfg.ElectionTimeoutMin))

	mux := http.NewServeMux()
	mux.Handle("/kv/", server.New(backend))
	mux.Handle("/raft/", raft.NewHandler(node))

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("%s listening on %s, data in %s, peers %v", cfg.NodeID, srv.Addr, cfg.DataDir, cfg.Peers)
	err = srv.ListenAndServe()
	backend.Close()
	log.Fatal(err)
}
