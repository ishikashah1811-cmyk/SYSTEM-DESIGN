# raftkv
A replicated key-value store built on Raft (work in progress). Currently: single-node, in-memory.

## Run
    go test ./...
    go run ./cmd/server

## Try it
    curl -X PUT localhost:3001/kv/name -d '{"value":"hello"}'
    curl localhost:3001/kv/name
    curl -X DELETE localhost:3001/kv/name

## Run three nodes
    docker compose up --build

The nodes listen on localhost:3001, 3002 and 3003. Until Raft is in place, each node is independent.

## Configuration
Environment variables, all optional:

| Variable | Default | Meaning |
|---|---|---|
| `NODE_ID` | `node1` | Name of this node |
| `PORT` | `3001` | HTTP port |
| `PEERS` | none | Comma-separated base URLs of the other nodes |
| `DATA_DIR` | `data/<NODE_ID>` | Where the write-ahead log is kept |
| `HEARTBEAT_INTERVAL` | `50ms` | How often the leader sends heartbeats |
| `ELECTION_TIMEOUT_MIN` / `_MAX` | `150ms` / `300ms` | Range for the random election timeout |

## Layout
    cmd/server/        wiring: config -> store -> HTTP API
    internal/config/   settings from environment variables
    internal/server/   HTTP API; talks to a Backend (Get for reads, Propose for writes)
    internal/store/    key-value state machine; every write goes through Apply(Command)
    internal/raft/     consensus: node state, RPC types, Transport interface
    internal/wal/      fsynced append-only log that persists Raft's state

Writes flow `server -> Backend.Propose -> (Raft) -> store.Apply`. `raft` treats
commands as opaque JSON and never imports `store`.

## Roadmap
- [x] Day 1: HTTP API over an in-memory store
- [ ] Day 2: write-ahead log (`internal/wal`): append records to a file, fsync, replay on startup
- [ ] Day 3: send RequestVote and AppendEntries to peers over HTTP (`internal/raft/http_transport.go`)
- [ ] Days 4-9: election timer, heartbeats, log replication, commit (`internal/raft/node.go`)
