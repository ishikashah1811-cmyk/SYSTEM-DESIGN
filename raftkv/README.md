# raftkv
A replicated key-value store built on Raft (work in progress). Currently: nodes elect a leader,
and each node saves its data to disk, but each still keeps its own data until replication is added.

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

The leader sends `append-entries` with no entries (a heartbeat) every 50ms. A node that hears
nothing from a leader for 150-300ms starts an election with `request-vote`.

## Leader election
Start three nodes on one machine, each in its own terminal (Git Bash on Windows):

    NODE_ID=node1 PORT=3001 PEERS=http://localhost:3002,http://localhost:3003 go run ./cmd/server
    NODE_ID=node2 PORT=3002 PEERS=http://localhost:3001,http://localhost:3003 go run ./cmd/server
    NODE_ID=node3 PORT=3003 PEERS=http://localhost:3001,http://localhost:3002 go run ./cmd/server

Once two are running, one of them logs `became leader with 2 of 3 votes` and the others log
`following`. Until then the first node keeps starting elections it cannot win, which is expected.
Ask any node what it believes:

    curl localhost:3001/raft/status
    {"id":"node1","role":"follower","term":1,"leader":"node2"}

Press Ctrl+C in the leader's terminal and, within about a second, the other two elect a new leader
in a higher term. Start the old leader again and it rejoins as a follower.

Each node saves its current term and vote to `data/<NODE_ID>/raft.log` before acting on them, so a
restarted node never votes twice in the same term.

To watch the same thing in a test, over real HTTP connections:

    go test ./internal/raft -run ThreeNodes -v

## Run three nodes with Docker
    docker compose up --build

The nodes listen on localhost:3001, 3002 and 3003, and elect a leader the same way.

## Configuration
Environment variables, all optional:

| Variable | Default | Meaning |
|---|---|---|
| `NODE_ID` | `node1` | Name of this node |
| `PORT` | `3001` | HTTP port |
| `PEERS` | none | Comma-separated base URLs of the other nodes, e.g. `http://node2:3000` |
| `DATA_DIR` | `data/<NODE_ID>` | Folder for `wal.log` (the data) and `raft.log` (term and vote) |
| `HEARTBEAT_INTERVAL` | `50ms` | How often the leader sends heartbeats |
| `ELECTION_TIMEOUT_MIN` / `_MAX` | `150ms` / `300ms` | Range for the random election timeout |

## Layout
    cmd/server/        wiring: config -> store -> HTTP API
    internal/config/   settings from environment variables
    internal/server/   HTTP API; talks to a Backend (Get for reads, Propose for writes)
    internal/store/    key-value state machine (Apply); Durable saves each write to the WAL first
    internal/raft/     consensus: leader election, RPC types, Transport, HTTP transport, /raft/ handlers
    internal/wal/      append-only JSON-lines file, fsync per record, replayed on startup

Writes today flow `server -> store.Durable -> wal.Append, then store.Apply`. With Raft they
will flow `server -> raft.Node -> wal + peers -> store.Apply`. `raft` treats commands as
opaque JSON and never imports `store`.

## Roadmap
- [x] Day 1: HTTP API over an in-memory store
- [x] Day 2: write-ahead log (`internal/wal`): append records to a file, fsync, replay on startup
- [x] Day 3: send RequestVote and AppendEntries to peers over HTTP (`internal/raft/http_transport.go`)
- [x] Days 4-9, part 1: leader election: election timer, voting rules, heartbeats, term and vote saved to disk
- [ ] Days 4-9, part 2: log replication and commit (`internal/raft/node.go`)
