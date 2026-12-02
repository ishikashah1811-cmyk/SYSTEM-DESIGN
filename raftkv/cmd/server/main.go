package main

import (
	"log"
	"net/http"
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

	// Single-node mode: writes are applied straight to the store. Once Raft
	// is in place, main opens the WAL in cfg.DataDir, starts a raft.Node,
	// passes the node to server.New instead of server.Direct, and mounts the
	// Raft RPC handler under /raft/.
	backend := server.Direct(store.New())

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
	log.Printf("%s listening on %s", cfg.NodeID, srv.Addr)
	log.Fatal(srv.ListenAndServe())
}
