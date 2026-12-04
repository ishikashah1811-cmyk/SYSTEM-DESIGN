# raftkv
A replicated key-value store built on Raft. Three nodes elect a leader; every write goes to the
leader, is copied to the others, and is confirmed once a majority of nodes have saved it to disk.
Clients can send reads and writes to any node: a follower passes them on to the leader. A read
always returns the latest confirmed value, even right after a leader change.
Every node keeps a full copy of the data, so the store keeps working, and loses nothing it
confirmed, while any one of the three nodes is down. Snapshots keep each node's log file short,
however many writes it has seen.

## Run
    go test ./...
    go run ./cmd/server

A single node with no `PEERS` is a cluster of one: it elects itself and accepts writes alone.

## Try it
    curl -X PUT localhost:3001/kv/name -d '{"value":"hello"}'
    curl localhost:3001/kv/name
    curl -X DELETE localhost:3001/kv/name

## Run three nodes
Start three nodes on one machine, each in its own terminal (Git Bash on Windows):

    NODE_ID=node1 PORT=3001 PEERS=node2=http://localhost:3002,node3=http://localhost:3003 go run ./cmd/server
    NODE_ID=node2 PORT=3002 PEERS=node1=http://localhost:3001,node3=http://localhost:3003 go run ./cmd/server
    NODE_ID=node3 PORT=3003 PEERS=node1=http://localhost:3001,node2=http://localhost:3002 go run ./cmd/server

`PEERS` names each of the other nodes and its address, so a node can find the leader by name.

Once two are running, one of them logs `became leader with 2 of 3 votes` and the others log
`following`. Ask any node what it believes:

    curl localhost:3001/raft/status
    {"id":"node1","role":"follower","term":1,"leader":"node2","lastIndex":1,"commitIndex":1,"snapshotIndex":0}

`lastIndex` is the index of the node's last log entry, and `commitIndex` the last one known to be
committed. A new leader always starts its term with an empty entry, so after the first election
both are 1. `snapshotIndex` is where the node's latest snapshot ends (see Snapshots below).

### Send requests to any node
    curl -X PUT localhost:3001/kv/name -d '{"value":"ishika"}'
    {"ok":true}
    curl localhost:3002/kv/name
    curl localhost:3003/kv/name

Only the leader can add a write to the log, and only the leader can vouch that its data is up
to date. Say node2 is the leader: a request sent to node1 is passed on to node2 (node1 knows
node2's address from `PEERS`), and node2's answer is passed back, so the client never needs to
know which node leads. A passed-on request carries a `Raftkv-Forwarded` header, and a node never
passes such a request on again, so it cannot bounce between nodes that briefly disagree about
the leader.

While the cluster is electing a new leader (about half a second after the leader fails),
requests get a `503` asking to try again:

    {"error":"there is no leader right now, an election may be in progress, try again"}
    {"error":"could not reach the leader: the write may or may not have been saved, try again","leader":"node2"}

### Up-to-date reads, or fast stale reads
By default a read returns the latest confirmed value: it sees every write that finished before
the read started, whichever node you send it to (see How a read works below).

Add `?stale=true` to read the node's own copy instead. It answers at once and keeps working
without a leader, but a follower's copy can be a moment behind, so it may miss the latest
writes (etcd calls these serializable reads):

    curl "localhost:3003/kv/name?stale=true"

### Nothing confirmed is lost
- Press Ctrl+C in the leader's terminal. Within about a second the other two elect a new leader,
  which still has every confirmed write, and writes to it keep working.
- Start the old leader again. It rejoins as a follower and receives the writes it missed.
- Stop both followers and write to the leader: after 5 seconds it answers
  `503 write not confirmed`, because it cannot reach a majority. That write may still be kept
  once the others return, or it may be dropped, so the client should retry it (see Retrying
  writes safely, next).
- Stop all three and start them again: every node rebuilds its data from its log.

To watch the same thing in a test, over real HTTP connections:

    go test ./internal/raft -run ThreeNodes -v

### Retrying writes safely
A `503` for a write means the node cannot tell whether it was saved: the leader may have saved
it and only the answer was lost. Sending the same PUT again is risky. If another client changed
the key in between, the retry would overwrite their change.

So a client can number its writes. It picks an ID, numbers its writes 1, 2, 3, sends both in
the `Raftkv-Client` and `Raftkv-Seq` headers, and sends a retry with the same number, to any
node:

    curl -X PUT localhost:3001/kv/name -H 'Raftkv-Client: ishika' -H 'Raftkv-Seq: 1' -d '{"value":"hello"}'
    {"ok":true}
    curl -X PUT localhost:3002/kv/name -d '{"value":"from someone else"}'
    {"ok":true}
    curl -X PUT localhost:3003/kv/name -H 'Raftkv-Client: ishika' -H 'Raftkv-Seq: 1' -d '{"value":"hello"}'
    {"duplicate":true,"ok":true}
    curl localhost:3001/kv/name
    {"key":"name","value":"from someone else"}

Every node remembers each client's latest write number and the answer that write got. A write
with the same number gets the same answer again and is not applied again, so the other client's
value stays. A retried DELETE still answers `"deleted":true`, where applying it twice would say
`false`. A write with an older number is a late copy of one the client already gave up on: it
gets `409 Conflict` and is not applied.

The rules for a client:
- one write at a time per ID: send write 2 once write 1 succeeded or you gave up on it (to write
  in parallel, use one ID per worker);
- a retry is the same request with the same number;
- writes without the headers work as before, but a retry of one is applied again.

Nodes remember the 10,000 clients that wrote most recently, and forget the least recent one
after that. The table is part of every snapshot, so a node restored from a snapshot still has
it. This is the method in section 6.3 of the Raft dissertation (client sessions), with a limit
on the number of clients instead of a time limit.

The Go client in `client/` does all of this:

    c := client.New("http://localhost:3001", "http://localhost:3002", "http://localhost:3003")
    err := c.Put(ctx, "name", "hello")

It picks a random ID and numbers its writes. When a node does not answer, or answers `502`, `503`
or `504`, it tries the next node, waiting 10ms, then 20ms, and so on up to 500ms between tries,
until a node answers or the context ends (after 10 seconds if the context has no deadline). If
it gives up on a write, the error is `client.ErrUnconfirmed`: the write may or may not have been
saved.

## How a write flows
1. `PUT /kv/name` reaches the leader, straight from the client or passed on by a follower. The
   server turns it into a command, `{"op":"put","key":"name","value":"ishika"}`.
2. The leader appends the command to its log, saves it to `raft.log` (fsync), and sends it to
   both followers in `append-entries`.
3. Each follower checks that its log matches the leader's up to that point, saves the entry
   (fsync), and replies yes.
4. With its own copy and one follower's, the leader has a majority (2 of 3): the entry is
   committed. The leader applies it to its key-value map and answers the client `{"ok":true}`.
   (A retry of a write that was already applied is committed too, but applying it changes
   nothing: every node finds the same client and number in its table and skips it.)
5. The next `append-entries` tells the followers the new commit index, and they apply the entry
   to their own maps.

If a follower's log does not match (it was down, or kept entries from an old leader that never
committed them), it replies no, with the index to retry from. The leader then sends the entries
from there on, and the follower replaces anything that conflicts.

## How a read works
A leader cannot simply answer from its own copy. If it has been cut off from the others, they
may already have elected a new leader and committed newer writes, and the old leader would not
know. So before every read the leader (Raft paper, section 8, "ReadIndex"):

1. Makes sure it knows what is committed: its first entry of the term, the empty entry it adds
   when elected, must be committed.
2. Notes its commit index, then sends a round of `append-entries` to the followers and waits
   until a majority (counting itself) answer in its term. That proves no newer leader existed
   when the read started, because a newer leader needs a majority's votes and a node that
   voted for one would answer with the newer term.
3. Answers from its copy, which already holds everything up to that commit index.

A cut-off leader never gets step 2's answers, so after 5 seconds it replies
`503 could not confirm this node is still the leader` instead of returning stale data. To see
it, freeze both followers (`kill -STOP <pid>` on Linux or macOS) and read from the leader;
`kill -CONT <pid>` brings them back.

## Node-to-node messages
Nodes talk to each other with the two Raft messages, each a JSON POST over HTTP:

| Path | Sent by | Means |
|---|---|---|
| `/raft/request-vote` | a candidate | "vote for me in this term" |
| `/raft/append-entries` | the leader | "add these log entries", or with none, "I am still the leader" |
| `/raft/install-snapshot` | the leader | "the entries you need are gone: here is my snapshot instead" |

The leader sends `append-entries` every 50ms, and right away when there is a new write. A node
that hears nothing from a leader for 150-300ms starts an election with `request-vote`. A node
only votes for a candidate whose log is at least as up to date as its own, so the winner always
has every committed write.

## What is saved to disk
Each node has one file, `data/<NODE_ID>/raft.log`, with one JSON line per change:

    {"term":1,"votedFor":"node2"}
    {"index":1,"entry":{"term":1,"command":null}}
    {"index":2,"entry":{"term":1,"command":{"op":"put","key":"name","value":"ishika"}}}

Lines with `term` and `votedFor` record the node's current term and vote, so it never votes
twice in one term. Lines with `index` and `entry` are log entries; an entry written again at an
index replaces the one there and everything after it. Each change is flushed to disk (fsync)
before the node acts on it. A half-written last line, left by a crash in the middle of a write,
is dropped on startup.

The key-value map itself is kept in memory. On startup it is rebuilt from the latest snapshot
and the committed entries after it.

## Snapshots
Without them, `raft.log` would keep every write ever made, and a restart would replay them all.
So every `SNAPSHOT_THRESHOLD` applied entries (1000 by default), each node on its own (Raft
paper, section 7):

1. Saves its whole key-value map as a snapshot, with the index and term of the last entry the
   snapshot covers.
2. Rewrites `raft.log` to hold just its term and vote, the snapshot, and the entries after it.
   The new file is written to `raft.log.tmp`, flushed to disk and renamed over `raft.log`, so a
   crash at any moment leaves either the whole old file or the whole new one.

After a snapshot up to index 10, the file looks like this:

    {"term":1,"votedFor":"node3"}
    {"snapshot":{"index":10,"term":1,"data":{"k1":"v1","k2":"v2","k3":"v3"}}}
    {"index":11,"entry":{"term":1,"command":{"op":"put","key":"k4","value":"v4"}}}

Log indexes keep counting from where the snapshot ends. A follower that was down for a while may
need entries the leader has already dropped. The leader then sends it the snapshot with
`install-snapshot`; the follower replaces its map with it, keeps any of its own entries that come
after it, and continues from there with `append-entries`.

To watch it, start the three nodes with `SNAPSHOT_THRESHOLD=5` in front of each command, write a
dozen keys, and look at `data/node1/raft.log`. Then stop one follower, write 20 more keys, and
start it again: the leader logs `installed a snapshot up to index ...` for it.

## Testing under failures
Two tests attack a cluster with random failures while clients keep writing and reading, then
check that it kept Raft's promises.

**`internal/raft/chaos_test.go`** runs clusters of 3 and of 5 nodes in one process, on a
simulated network. Every 50 to 300ms it does one of these:
- crashes a node: its memory is lost, only what it saved stays;
- restarts a crashed node;
- splits the cluster into two groups that cannot reach each other;
- cuts one link in one direction only;
- heals the network, and half the time makes it flaky.

A flaky network loses 10% of messages and 10% of replies: in the second case the node acted on
the message, but the sender never hears back. It also delivers 10% of messages a second time,
later, and delays every message by up to 20ms, so messages arrive out of order. Three clients
keep proposing writes, and two keep reading with ReadIndex.

**`cmd/server/crash_test.go`** runs three real server processes, which talk over HTTP through
proxies the test controls. It does one of these every 100 to 600ms:
- kills a node with SIGKILL, so it gets no chance to clean up;
- restarts a node;
- cuts one node off from the other two;
- cuts one link in one direction;
- makes a link lose its replies;
- heals the network.

Readers send reads to random nodes. Writers use the Go client, so a write that fails is retried
on the other nodes, with the same number, for up to 3 seconds.

At the end, both tests bring every node back, wait for the cluster to recover, and check that:
- no two nodes were ever leader in the same term;
- every node applied the same writes in the same order;
- every confirmed write is on every node, at the position `Propose` reported (in-process test);
- a write whose client never heard back is on every node or on none, and no write is applied twice;
- every read that answered saw every write confirmed before the read began;
- no node crashed on its own, panicked or had a data race (real processes, under `-race`).

They run as part of `go test ./...`, for 2 seconds per cluster size and 5 seconds respectively.
To watch one, or run it for longer:

    go test ./internal/raft -run RandomFaults -v
    CHAOS_TIME=1m go test -race ./cmd/server -run Crashes -v

`CHAOS_SEED`, which the in-process test prints, repeats its schedule of faults (thread timing
still varies). `-short` shortens the in-process test and skips the one with real processes.

**What they found.** A follower could stay stuck for 30 seconds after the network was healthy
again. The leader had dropped the entries that follower needed, so it had to send a snapshot.
When the snapshot or its answer was lost, the leader waited 30 seconds for an answer, and could
send that follower nothing else meanwhile. Now the wait depends on the snapshot's size: ten
election timeouts plus a second per megabyte, so 3 seconds for a small store with the default
settings. Also, `Stop` now gives up on messages still on their way instead of waiting for them.

**What retries changed.** In three 10-second runs of the real-process test without retries,
430 to 822 writes per run ended unconfirmed. With the Go client's retries, 3 or 4 per run did,
out of 1,247 to 2,036 writes. In each run, 3 to 9 retries found their write already saved (the
first try had gone through and only its answer was lost); without write numbers, each of those
would have been applied twice.

## Run three nodes with Docker
    docker compose up --build

The nodes listen on localhost:3001, 3002 and 3003 (node1, node2 and node3).

## Configuration
Environment variables, all optional:

| Variable | Default | Meaning |
|---|---|---|
| `NODE_ID` | `node1` | Name of this node |
| `HOST` | every interface | Address to listen on; `127.0.0.1` accepts connections from this machine only |
| `PORT` | `3001` | HTTP port |
| `PEERS` | none | The other nodes as `NODE_ID=URL`, comma-separated, e.g. `node2=http://node2:3000,node3=http://node3:3000` |
| `DATA_DIR` | `data/<NODE_ID>` | Folder for `raft.log` |
| `HEARTBEAT_INTERVAL` | `50ms` | How often the leader sends `append-entries` |
| `ELECTION_TIMEOUT_MIN` / `_MAX` | `150ms` / `300ms` | Range for the random election timeout |
| `SNAPSHOT_THRESHOLD` | `1000` | Take a snapshot after this many new entries; `0` turns snapshots off |

## Layout
    cmd/server/        wiring: config -> raft.log -> Raft node -> HTTP API; crash_test.go runs
                       three real server processes and kills them
    internal/config/   settings from environment variables
    internal/server/   HTTP API; passes requests on to the leader; Replicated turns writes into
                       Raft commands and checks reads with ReadIndex; StateMachine connects the
                       store to Raft
    internal/store/    key-value state machine: Apply one command, Get a value, Snapshot and
                       Restore the whole map; remembers each client's latest write, so a retry
                       is not applied twice
    client/            Go client: retries on other nodes, numbers its writes
    internal/raft/     consensus: leader election, log replication, commit, ReadIndex,
                       snapshots, storage, HTTP transport; chaos_test.go runs clusters
                       through random failures
    internal/wal/      JSON-lines file: append with fsync per batch, replay on startup, rewrite
                       atomically

A write flows `server (passed on to the leader if needed) -> raft.Node.Propose -> raft.log + peers
-> commit -> store.Apply` on every node. `raft` treats commands as opaque JSON and never imports `store`.

## Roadmap
- [x] Day 1: HTTP API over an in-memory store
- [x] Day 2: write-ahead log (`internal/wal`): append records to a file, fsync, replay on startup
- [x] Day 3: send RequestVote and AppendEntries to peers over HTTP (`internal/raft/http_transport.go`)
- [x] Days 4-9, part 1: leader election: election timer, voting rules, heartbeats, term and vote saved to disk
- [x] Days 4-9, part 2: log replication and commit: writes go through the leader and are confirmed by a majority
- [x] Followers pass requests on to the leader, so clients can use any node
- [x] Up-to-date reads (Raft section 8, ReadIndex), plus `?stale=true` for fast local reads
- [x] Snapshots and log trimming (Raft section 7), with `install-snapshot` for followers that fall behind
- [x] Crash testing: random crashes, restarts and network failures, in one process and with real
      server processes
- [x] Safe retries: numbered writes are applied once however often they are retried (Raft
      dissertation section 6.3), and a Go client that retries on other nodes
- [ ] Benchmarks
