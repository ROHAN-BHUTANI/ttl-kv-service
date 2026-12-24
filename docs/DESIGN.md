# Design note: replicating ttl-kv-service with Raft

## Goal and non-goals

Goal: make the store survive the loss of a minority of nodes without losing
any write that was acknowledged to a client, while keeping the original HTTP
API. Non-goals: horizontal scale-out of data (every node holds every key),
dynamic membership, multi-key transactions, multi-region operation.

## Alternatives considered

| Option | Why not (here) |
| --- | --- |
| Primary/backup with async replication | Acknowledged writes can be lost on failover. Not what this project is trying to show. |
| Writing Raft from scratch | Subtle (log matching, membership, snapshots). A hand-rolled version would be less trustworthy than the library, and the tests below would be testing my Raft rather than my system. |
| etcd/Consul as a backing store | Moves the interesting part out of the project. |
| **`hashicorp/raft` library + own state machine** | Chosen. Raft is the library's job; the project's job is the state machine, the client contract, and proving the contract under faults. |

## Architecture

* Each node runs the original in-memory store as a **replicated state
  machine** (`internal/cluster/fsm.go`). Writes are encoded as log commands
  (`set` / `del`), committed by Raft, then applied in log order on every node.
* The HTTP layer talks to a `Backend` interface (`internal/api`). Standalone
  mode uses the store directly; cluster mode uses `cluster.Node`.
* Membership is **static**: every node is started with the same peer list and
  bootstraps the same configuration on first start (the library supports
  this when the configurations are identical).
* Raft log and stable state live in BoltDB (`raft-boltdb`), snapshots on disk;
  transport is TCP. `DATA_DIR` unset means in-memory (no durability).

## Client-visible contract

| Operation | Behaviour |
| --- | --- |
| `PUT`/`DELETE` | Served by the leader. `204` is returned only after a majority of nodes have the entry in their durable logs and the leader has applied it. A follower answers `307` with the leader's URL (`Location`); with no known leader or during an election: `503` + `Retry-After`. |
| `GET` (default) | **Linearizable.** Only the leader answers; it first confirms with a majority that it is still leader (`VerifyLeader`), and only after it has applied everything committed in earlier terms (`Barrier` on election). Followers redirect. |
| `GET ?stale=true` | Served from the local replica of any node. Fast and available on followers, but may lag the leader and may be missing recent writes. |
| TTL | The leader converts `ttl` into an **absolute deadline** before logging the entry, so all replicas agree on the deadline and replay after restart yields the same state. |

## What it guarantees

Assuming a majority of nodes is up and can talk to each other, and disks do
what `fsync` promises:

1. **No acknowledged write is lost** across leader crash, follower partition,
   restart of any node, or restart of the whole cluster. (Tested.)
2. **Replicas converge**: after faults heal, every node holds the same data.
   (Tested.)
3. **A deposed or isolated leader cannot acknowledge a write or serve a
   linearizable read.** Its writes cannot reach a majority; its `VerifyLeader`
   fails. (Tested.)
4. At most one leader per term (inherited from Raft).

## What it does not guarantee

* **No availability without a majority.** With 2 of 3 nodes down, writes and
  linearizable reads fail (by design, rather than risk divergence).
* **Unknown outcome on timeout / leadership loss.** If a write fails with 503
  after being sent, it may or may not have committed. `PUT` is idempotent, so
  retrying is safe; a retried `DELETE` may report 404 even though the first
  attempt deleted the key. There are no client request IDs or exactly-once
  sessions.
* **Stale reads on request.** `?stale=true` is not linearizable.
* **TTL expiry uses each node's wall clock.** Deadlines are agreed, but
  *when a replica considers a key expired* depends on its own clock. Clock
  skew between nodes means a key can be visible on one node slightly after it
  is gone on another (stale reads only; linearizable reads come from the
  leader's clock). Expiry is not itself a log entry, so there is no
  tombstone replication.
* **Crash model.** Tests stop nodes cleanly (Raft shutdown, listener closed)
  and restart them from disk. They do not simulate power loss mid-`fsync`,
  disk corruption, or Byzantine behaviour. Durability rests on BoltDB and the
  OS honouring `fsync`.
* **Static membership.** Adding/removing nodes requires editing config and
  restarting; membership change is not exposed.
* **No auth, no TLS** on either the HTTP API or the Raft transport. Do not
  expose it beyond a trusted network.
* **Full copy per node** and a single state-machine goroutine: replication
  adds availability, not capacity. Write throughput is bounded by fsync and
  the leader (see measured numbers in the README).
* **Snapshot cost.** Snapshots serialize the whole map as JSON; fine for the
  small data sets here, not for large ones.

## How faults are tested

`internal/cluster` runs real nodes (real Raft, BoltDB log on disk, real HTTP)
in one process. Only the Raft transport is in-memory so that individual links
can be cut. Clients use HTTP, follow redirects and retry, and keep a ledger of
writes that received `204`. After each scenario the test asserts (a) every
ledger entry is readable with a linearizable read, (b) every ledger entry is
present on every node, (c) all nodes hold identical data.

Scenarios: kill the leader under write load then restart it; partition a
follower under load then heal; isolate the leader (it must refuse writes and
strong reads, and its un-acked write must not appear afterwards); restart all
nodes; rolling restart of each node under load; a follower that falls behind
the leader's truncated log and must be repaired with a snapshot; TTL expiry on
all replicas. All run under `go test -race`.

Unacknowledged writes (client timed out) may legitimately appear in the final
state, so the checks are "acked is a subset of state" and "all nodes equal",
not "state equals acked".
