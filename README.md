# Fault-Tolerant Key-Value Store on Raft

A replicated key-value store in Go, built on my own implementation of the
[Raft](https://raft.github.io/raft.pdf) consensus algorithm. Run it on three
or five machines and it keeps answering `get`, `put` and `append` as long as
a majority of them are up and can talk to each other: through crashes,
restarts, dropped messages and network partitions.

**[Watch a live cluster in your browser](https://jtech3029.github.io/raft-kv/)**: five of these servers compiled to
WebAssembly, with the messages between them slowed down enough to see.
Crash the leader, unplug servers, and watch it recover.

No dependencies outside the Go standard library.

## Quick start

Needs Go 1.20 or later.

```
go install ./cmd/...        # or: go build -o bin/ ./cmd/...
```

Start a three-server cluster (here all on one machine; in real use, one per
machine). Every server gets the same `-cluster` list and its own `-id` and
`-data` directory:

```
CLUSTER=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
kvserver -id 0 -cluster $CLUSTER -data ./data0 &
kvserver -id 1 -cluster $CLUSTER -data ./data1 &
kvserver -id 2 -cluster $CLUSTER -data ./data2 &
```

Talk to it:

```
$ export KVCTL_SERVERS=$CLUSTER          # or pass -servers each time
$ kvctl put color blue
$ kvctl append color -green
$ kvctl get color
blue-green
$ kvctl status
0  127.0.0.1:7001           follower  term 1
1  127.0.0.1:7002           leader    term 1
2  127.0.0.1:7003           follower  term 1
```

Kill any one server (even with `kill -9`) and the other two carry on. Start
it again with the same `-id` and `-data` and it catches up. Stop all three
and start them again and the data is still there.

### `kvserver`

| flag       | meaning                                                              |
|------------|----------------------------------------------------------------------|
| `-cluster` | `host:port` of every server, comma-separated, same order everywhere  |
| `-id`      | this server's position in `-cluster`, counting from 0                |
| `-data`    | directory for this server's state; reuse it when restarting          |
| `-listen`  | address to bind, if different from its `-cluster` entry (e.g. `:7001`) |

### `kvctl`

```
kvctl [-servers host:port,...] [-timeout 5s] get KEY | put KEY VALUE | append KEY VALUE | status
```

`get` exits with status 1 if the key does not exist. If no leader answers
within `-timeout`, `kvctl` exits with status 1; a write that timed out may or
may not have been applied.

### From Go

```go
clerk := kv.NewClerk([]string{"host0:7001", "host1:7001", "host2:7001"})
defer clerk.Close()

err := clerk.Put(ctx, "color", "blue")
value, found, err := clerk.Get(ctx, "color")
```

## How it works

**Raft (`raft/`)**

- *Leader election*: randomized 150-300 ms election timeouts; a server only
  votes for a candidate whose log is at least as up to date as its own.
- *Log replication*: the leader sends its log with every `AppendEntries`, and
  followers replace whatever diverges. An entry is committed once a majority
  has it and the leader is still in the term that created it.
- *Persistence*: the term, vote and log are written to disk, atomically and
  with an fsync, before any reply that depends on them, so a server that
  crashes and restarts picks up where it left off.

**Key-value service (`kv/`)**

- Each server is a Raft peer plus a state machine (a map). Every request,
  reads included, goes through the Raft log and is applied in log order, so
  clients see linearizable results and a server cut off from the majority
  never answers with stale data.
- *Exactly-once writes*: every client has a random ID and numbers its
  requests. A retry reuses the same number, and servers remember the highest
  number applied per client, so a write that was retried after a timeout or a
  leader change is applied only once.
- The client remembers which server answered last and tries it first.

**Network (`transport/`)**: `net/rpc` over TCP. Connections are made lazily
and remade after failures, and every call has a timeout, so a dead or
unreachable server never blocks the others.

## Layout

```
cmd/kvserver/   the server binary
cmd/kvctl/      the command-line client
kv/             server.go: the replicated state machine and its RPC handlers
                client.go: Clerk, the client library
                node.go:   wires a server to the network and its data directory
raft/           raft.go:    the Raft peer (election, replication, persistence)
                storage.go: on-disk and in-memory state storage
                service.go: net/rpc adapter
transport/      RPC client (reconnecting, with timeouts) and server
demo/           the browser demo: the same servers on a simulated, visible network
docs/           the demo page (GitHub Pages); rebuild the module with
                GOOS=js GOARCH=wasm go build -ldflags="-s -w" -o docs/raftkv.wasm ./demo
```

## Tests

```
go test ./...          # about 30 s
go test -race ./...
```

- `raft/` runs clusters in-process and checks elections, agreement, that
  nothing commits without a majority, that a deposed leader's uncommitted
  entries are discarded, and recovery from saved state. Every test also
  checks that all servers apply the same commands in the same order.
- `kv/` starts real nodes on localhost TCP ports with on-disk state, and puts
  a fault injector between them that can partition the servers and drop or
  delay requests and replies. With up to 5 servers and 5 concurrent clients
  it checks that every acknowledged write is applied exactly once and in
  order, that a minority partition answers neither reads nor writes, and that
  data survives leader crashes and a restart of the whole cluster. The last
  test does all of it at once: clients append for several seconds over a
  lossy network while servers are randomly partitioned, crashed and
  restarted.

## Limitations

This is a small, readable implementation, not a replacement for etcd.

- **No authentication or encryption.** Anyone who can reach a server's port
  can read and write. Run it on a trusted network only.
- **No log compaction or snapshots, and the whole log is sent and saved each
  time.** The leader sends its full log on every `AppendEntries` instead of
  tracking a per-follower `nextIndex`, and each write rewrites the whole
  state file. Both get slower as the log grows, so this suits small data
  sets and modest write volumes. A restart replays the log from the start.
- **Fixed membership.** The `-cluster` list cannot change once the cluster
  has started. Don't restart a server with a different `-id`, `-cluster` or
  an empty `-data` directory: Raft's guarantees depend on each server
  remembering what it promised.
- **Clients need the full server list**; a follower does not forward requests
  to the leader.
- The per-client table used for exactly-once writes is never trimmed.

## Background

This started as the Raft and key-value assignments of Princeton's COS 418
(Distributed Systems), which ran on a simulated network. The consensus and
state-machine logic is from that work; the transport, disk storage, server
and client binaries and the test suite were written to make it a real
server.
