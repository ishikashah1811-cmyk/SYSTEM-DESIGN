package main

import (
	"log"
	"net/http"
	"path/filepath"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/config"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/server"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/store"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	// Single-node mode: every write is saved to the write-ahead log, then
	// applied to the in-memory store, and the log is replayed on restart.
	// Once Raft is in place, the Raft node takes over the log, becomes the
	// backend, and its RPC handler is mounted under /raft/.
	backend, err := store.Open(filepath.Join(cfg.DataDir, "wal.log"))
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("/kv/", server.New(backend))

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("%s listening on %s, data in %s", cfg.NodeID, srv.Addr, cfg.DataDir)
	err = srv.ListenAndServe()
	backend.Close()
	log.Fatal(err)
}
