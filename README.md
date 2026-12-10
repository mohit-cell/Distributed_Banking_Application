# Distributed Banking Application

A terminal-based distributed systems prototype for account balances and transfers. It partitions 9,000 accounts across three shards, runs three replica processes per shard, uses a Paxos-style replicated log for transfers, and coordinates transfers between shards with a two-phase commit flow. Node processes communicate over gRPC and store balance snapshots, shard assignments, and write-ahead log entries in Redis.

This repository is an implementation of a course project, not a production banking service. The assignment text in [`description/proj_dscrpn.txt`](description/proj_dscrpn.txt) describes the intended system; the sections below describe what the checked-in code currently does. Source history and attribution are recorded in [`SOURCE.md`](SOURCE.md).

## At a glance

| Item | Current implementation |
| --- | --- |
| Accounts | IDs `1` through `9000`, initialized to a balance of `10` on each replica |
| Node processes | **9** gRPC servers, `n1` through `n9` |
| Shards | **3** clusters, each with **3** replicas |
| Quorum | **2 of 3** replicas within a cluster (`F = 1`) |
| Storage | One local Redis server shared by all processes, with separate keys for each node |
| Client services | CSV workload runner on the terminal; its gRPC control endpoint listens on `127.0.0.1:6000` |
| Networking | Fixed `localhost` addresses; gRPC uses insecure local transport |
| Interface | Command line only; there is no web UI or HTTP API |

### Topology and ports

| Cluster | Initial account range | Replicas and gRPC ports |
| --- | --- | --- |
| `c1` | `1–3000` | `n1:50051`, `n2:50052`, `n3:50053` |
| `c2` | `3001–6000` | `n4:50054`, `n5:50055`, `n6:50056` |
| `c3` | `6001–9000` | `n7:50057`, `n8:50058`, `n9:50059` |

Redis listens on `localhost:6379`. The CSV client's control server uses port `6000`, so a full CSV run has nine node servers, one client-control server, and one Redis server. The benchmarking executable is a separate client process; it does not start the control server.

```mermaid
flowchart LR
    C[CSV client or benchmark] --> A[c1: n1 n2 n3<br/>accounts 1–3000]
    C --> B[c2: n4 n5 n6<br/>accounts 3001–6000]
    C --> D[c3: n7 n8 n9<br/>accounts 6001–9000]
    A <-->|cross-shard coordination| B
    B <-->|cross-shard coordination| D
    A --> R[(Redis :6379)]
    B --> R
    D --> R
    C --> R
```

## How the system works

### Accounts and storage

The initial shard assignment is range based. The mapping is stored in the Redis `shardmap` hash, with account ID as the field and cluster number as its value. Each node also keeps its shard's balances in memory and writes balance values to a Redis hash named `node:<node-id>`. Cross-shard preparation writes JSON write-ahead entries to `wal:<node-id>` and keeps corresponding entries in memory. All nine nodes connect to the **same** Redis instance; the Redis keys separate their data logically, but Redis itself is a shared dependency.

At node startup, `NewNode` initializes every account in that node's initial range to `10` and writes those values to Redis. Starting the CSV client or benchmark **overwrites the shard map with the original range mapping**. At the start of each CSV test set, or before a benchmark, the client sends a flush RPC that resets node logs, locks, leader state, and balances to `10` according to that mapping. Do not use a run as a way to preserve balances or reshard assignments from an earlier run.

### Reads

A balance request `(account)` is routed to the account's current shard using `shardmap`. The client tries its known leader, then the cluster's first node, then other replicas. `ReadClientBalance` returns the selected node's in-memory balance if that node is alive and its cluster has at least two listed live replicas. It does not run a consensus round for the read.

### Transfers within one shard

For `(sender, receiver, amount)` when both accounts map to the same cluster, the leader checks for a live majority and tries to lock both accounts. It proposes the request with a ballot and sequence number, sends `ACCEPT` to its live peers, and commits after the code counts a two-replica quorum. Replicas execute committed entries in sequence order, debit the sender, credit the receiver, update their Redis balance hashes, and record a reply. A lock conflict skips the transaction; insufficient funds cause execution to report failure.

### Transfers across shards

The sender's cluster acts as coordinator and the receiver's cluster as participant. The coordinator checks the sender balance and live majorities, proposes a prepare entry for the debit, finds the participant leader, and requests preparation of the credit. Each cluster uses its local replicated log during preparation; the code writes old and new balance values to its write-ahead log. The coordinator then sends commit or abort decisions to both clusters through `CommitOrAbort2PC`. On abort, the in-memory value is restored from the write-ahead entry; on completion, the entry is deleted.

This is a prototype of two-phase commit. The implementation has incomplete failure recovery for in-flight cross-shard transactions and does not provide a production-grade atomicity guarantee. In particular, an abort restores in-memory balances but the current abort handler does not rewrite the restored value to Redis. Treat cross-shard results under process failures as experimental.

### Elections, failures, and catch-up

Within each three-node cluster, nodes use randomized election timers (about one to two seconds), `PREPARE`/`PROMISE` messages, and `NEW-VIEW` messages to choose a leader. A leader sends periodic heartbeats. After recovery, a follower can fetch committed log entries from its leader and execute missing entries. The client initially tries `n1`, `n4`, and `n7` for the three clusters, but those addresses are starting guesses; an election determines the actual leader. CSV `F(n)` and `R(n)` commands simulate a node becoming unavailable or available through RPC status updates; they do not stop or restart an operating-system process.

### Resharding and performance

Transfers reported successful by the client are recorded in the client manager. `ComputeReshardMoves` builds a weighted account-to-account transaction graph and greedily proposes moves that reduce cross-shard edges while keeping cluster sizes between 2,950 and 3,050 accounts. It makes up to five passes. The benchmark prints proposed moves without applying them. The `client-funcns` `reshard` mode applies proposed mapping changes, but its current migration path writes a balance of `10` for moved accounts rather than carrying over the old value. Use that mode only with disposable test data.

The benchmark generates read-only, within-shard, and cross-shard operations. `-skew` is the probability of selecting from the hot set, which is accounts `1–90`; otherwise it selects uniformly from all 9,000 accounts. It reports attempted operations, success and failure counts, average latency, p50/p90/p99 latency, and throughput. The CSV client also records performance for each test set; its control service exposes throughput, average latency, and p50/p95/p99 values.

## Requirements

- Go **1.25.1 or newer compatible version**, as declared in [`go.mod`](go.mod).
- A Redis server reachable at `localhost:6379`.
- Free local TCP ports `50051–50059` and `6000`.
- A terminal that can run several processes. The commands below use a POSIX shell (`bash` or `zsh`).

Dependencies are pinned in `go.mod` and `go.sum`. The generated protobuf Go files are already checked in, so `protoc` is **not** needed to build or run the project.

## Run locally

Run every command from the repository root. Use separate terminals for Redis, the node processes, and a workload client.

### 1. Download dependencies and build the node executable

```sh
git clone https://github.com/mohit-cell/Distributed_Banking_Application.git
cd Distributed_Banking_Application
go mod download
go build -o /tmp/banking-node ./cmd/node
```

### 2. Start Redis

With Redis installed locally, run this in its own terminal:

```sh
redis-server --port 6379
```

You can confirm it is reachable with `redis-cli ping`, which should print `PONG`. The code does not configure a Redis password or TLS.

### 3. Start all nine nodes

From the repository root, run this in a dedicated terminal. Keep the terminal open while you run the client:

```sh
for id in $(seq 1 9); do
  /tmp/banking-node -id "$id" >"/tmp/banking-node-$id.log" 2>&1 &
done
```

The processes listen on the ports in the topology table. Each node log is written to `/tmp/banking-node-<id>.log`. You can inspect one with `tail -f /tmp/banking-node-1.log`. In the dedicated node terminal, `kill $(jobs -p)` stops its background jobs after the run.

### 4A. Run the included CSV example

```sh
go run ./cmd/client -csv examples/basic.csv
```

The client shows each test set and waits for **Enter** before running it. It then marks the listed nodes live, resets their test state, waits briefly for elections, and submits the set's requests. After all sets, it waits for another **Enter** so the control endpoint remains available for inspection. Transactions between failure/recovery commands are launched concurrently, so the example's reads are not guaranteed to observe a particular transaction order.

### 4B. Or run a generated benchmark

Run this instead of the CSV client when you want aggregate workload measurements:

```sh
go run ./cmd/benchmarking \
  -duration 30 \
  -concurrency 5 \
  -transactions 1000 \
  -read-only 0.7 \
  -intra-shard 0.2 \
  -cross-shard 0.1 \
  -skew 0.0
```

The three operation fractions must add to `1.0`; `-skew` must be between `0` and `1`. `-transactions 0` means no operation-count limit, so the run ends when `-duration` expires. The benchmark resets all nodes before it starts and requires them to be reachable.

## CSV test files

The CSV client takes `-csv <path>`. The file must have a header and three columns: `Set`, `Transaction`, and `LiveNodes`. A nonempty `Set` starts a new test set. List the live nodes on that row; subsequent rows in the same set can leave `Set` and `LiveNodes` empty. Quote cells containing commas, as shown in [`examples/basic.csv`](examples/basic.csv).

| Transaction cell | Meaning |
| --- | --- |
| `"(1)"` | Read account `1` |
| `"(1,2,3)"` | Transfer `3` from account `1` to account `2` |
| `F(n2)` | Mark node `n2` failed for subsequent operations |
| `R(n2)` | Mark node `n2` recovered and retry queued work |

The parser assigns each request a monotonically increasing time value across sets. It expects each row to have all three CSV columns. There is no interactive command prompt for entering transactions one at a time; the input is a CSV file or the generated benchmark.

## Inspect a running system

The utility at `cmd/client-funcns` is a one-shot command. Use `-node 0` to query all nine nodes where supported. Run these from another terminal after starting the nodes:

```sh
go run ./cmd/client-funcns -mode balances -client 1
go run ./cmd/client-funcns -mode db -node 0
go run ./cmd/client-funcns -mode log -node 1
go run ./cmd/client-funcns -mode status -node 1 -seq 1
go run ./cmd/client-funcns -mode view -node 1
```

`balances` prints the account value on its three shard replicas. `db` prints balances for accounts the node considers modified in the current set, rather than all 3,000 accounts. `log` prints recorded protocol messages; `status` reports a sequence entry as `A` (accepted), `C` (committed), `E` (executed), or `X` (not found); `view` prints recorded leader changes.

While the **CSV client is still running** and waiting at its final prompt, these modes can query its control server:

```sh
go run ./cmd/client-funcns -mode performance
go run ./cmd/client-funcns -mode reshard
```

`performance` reads the client's recorded metrics. **`reshard` changes the Redis shard mapping and resets moved account balances to `10` in the destination shard** in the current implementation. Do not use it when you need to retain test balances. The standalone benchmark does not open port `6000`, so these control modes are unavailable during a benchmark-only run.

## Code map

| Path | Responsibility |
| --- | --- |
| [`cmd/node`](cmd/node) | Starts one numbered gRPC node and connects it to Redis |
| [`cmd/client`](cmd/client) | Loads CSV sets, resets node test state, runs requests, hosts the client-control service |
| [`cmd/benchmarking`](cmd/benchmarking) | Generates and measures a configurable workload |
| [`cmd/client-funcns`](cmd/client-funcns) | Prints balances, logs, status, views, and performance; can apply reshard moves |
| [`internal/node`](internal/node) | Election, heartbeats, replicated log, transaction execution, two-phase commit RPC handlers, catch-up |
| [`internal/client`](internal/client) | CSV parsing, routing, retry logic, workload coordination, performance, reshard planning |
| [`internal/benchmarking`](internal/benchmarking) | Workload generator, benchmark setup, metrics |
| [`internal/database`](internal/database) | Redis balance, write-ahead log, and shard-map operations |
| [`internal/common`](internal/common) | Shared node and shard constants and helpers |
| [`proto`](proto) | Source protobuf messages and gRPC service definitions |
| [`pb/bank-application/pb`](pb/bank-application/pb) | Generated Go protobuf and gRPC code used by the executables |
| [`bank-application/pb`](bank-application/pb) | An additional checked-in generated protobuf copy; the main executables import the path above |

## Current limits

- The cluster count, node count, localhost ports, Redis address, and initial account ranges are fixed in code. Running nodes on different machines requires configuration and address changes.
- A single Redis process is shared by all nine nodes. Node logs, locks, and leader state are mainly in memory; restarting a node initializes its balances to `10` rather than replaying a durable replicated state.
- The CSV parser assumes a well-formed three-column file. The example file follows that format.
- The reshard command currently replaces moved balances with `10`. The benchmark only prints proposed moves.
- The transfer client treats a non-error RPC response as success without checking its `result` boolean. Reported successes and reshard history can therefore include transfers whose execution returned `false`.
- Cross-shard recovery and rollback are incomplete, so this code should be used for study and controlled experiments, not real funds.
- Generated protobuf packages appear in two paths. Edit the `.proto` sources when changing the RPC contract and regenerate the package imported by the commands.

To check that the source compiles, run `go test ./...`. The repository currently has no automated test cases; this command builds the packages and runs Go's default checks.
