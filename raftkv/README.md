# raftkv
A replicated key-value store built on Raft (work in progress). Currently: single-node, saved to disk.

## Run
    go test ./...
    go run ./cmd/server

## Try it
    curl -X PUT localhost:3001/kv/name -d '{"value":"hello"}'
    curl localhost:3001/kv/name
    curl -X DELETE localhost:3001/kv/name

## Data survives restarts
Every write is appended to `data/<NODE_ID>/wal.log` and flushed to disk (fsync) before the
reply is sent, then applied in memory. On startup the log is replayed to rebuild the data.
A half-written last line, left by a crash in the middle of a write, is dropped.

## Node-to-node messages
Nodes talk to each other with the two Raft messages, each a JSON POST over HTTP:

| Path | Sent by | Means |
|---|---|---|
| `/raft/request-vote` | a candidate | "vote for me in this term" |
| `/raft/append-entries` | the leader | "add these log entries", or with none, "I am still the leader" |

To see three nodes exchange them over real HTTP connections:

    go test ./internal/raft -run ThreeNodes -v

To send one to a running node yourself:

    curl -X POST localhost:3001/raft/request-vote -d '{"term":1,"candidateId":"node2","lastLogIndex":0,"lastLogTerm":0}'

Every node can send and answer them now. Nodes start sending them on their own once the
election timer is in place (Days 4-9); until then each reply is still a placeholder.

## Run three nodes
    docker compose up --build

The nodes listen on localhost:3001, 3002 and 3003. Until Raft is in place, each node is independent.

## Configuration
Environment variables, all optional:

| Variable | Default | Meaning |
|---|---|---|
| `NODE_ID` | `node1` | Name of this node |
| `PORT` | `3001` | HTTP port |
| `PEERS` | none | Comma-separated base URLs of the other nodes, e.g. `http://node2:3000` |
| `DATA_DIR` | `data/<NODE_ID>` | Folder for the write-ahead log, `wal.log` |
| `HEARTBEAT_INTERVAL` | `50ms` | How often the leader sends heartbeats |
| `ELECTION_TIMEOUT_MIN` / `_MAX` | `150ms` / `300ms` | Range for the random election timeout |

## Layout
    cmd/server/        wiring: config -> store -> HTTP API
    internal/config/   settings from environment variables
    internal/server/   HTTP API; talks to a Backend (Get for reads, Propose for writes)
    internal/store/    key-value state machine (Apply); Durable saves each write to the WAL first
    internal/raft/     consensus: node state, RPC types, Transport, HTTP transport and /raft/ handler
    internal/wal/      append-only JSON-lines file, fsync per record, replayed on startup

Writes today flow `server -> store.Durable -> wal.Append, then store.Apply`. With Raft they
will flow `server -> raft.Node -> wal + peers -> store.Apply`. `raft` treats commands as
opaque JSON and never imports `store`.

## Roadmap
- [x] Day 1: HTTP API over an in-memory store
- [x] Day 2: write-ahead log (`internal/wal`): append records to a file, fsync, replay on startup
- [x] Day 3: send RequestVote and AppendEntries to peers over HTTP (`internal/raft/http_transport.go`)
- [ ] Days 4-9: election timer, heartbeats, log replication, commit (`internal/raft/node.go`)
