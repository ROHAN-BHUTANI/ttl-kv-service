# ttl-kv-service

A small in-memory key-value store with per-key TTL, written in Go, that can run **standalone** or as a **3-node Raft-replicated cluster** (leader election, log replication, leader redirect, snapshots, on-disk log). It is a learning project; see [Limitations](#limitations) before relying on it.

The replication layer uses [`hashicorp/raft`](https://github.com/hashicorp/raft) for consensus; the state machine, client contract and fault tests are this project's own. Design and guarantees: [docs/DESIGN.md](docs/DESIGN.md).

## Architecture

```mermaid
flowchart LR
    C[Client] -->|HTTP| F[Follower]
    C -->|HTTP| L[Leader]
    F -. "307 Location: leader" .-> C
    subgraph Node
      A[HTTP API] --> B[Backend]
      B --> R[Raft: log on BoltDB + snapshots]
      R --> FSM[State machine: map + RWMutex + TTL]
      J[Janitor] --> FSM
    end
    L <-->|AppendEntries / votes over TCP| F
    L <--> F2[Follower 2]
```

- `internal/store`: map guarded by `sync.RWMutex`; lazy TTL expiry on read plus a janitor sweep.
- `internal/cluster`: Raft node + state machine. The leader turns `ttl` into an absolute deadline before logging, so all replicas agree.
- `internal/api`: HTTP routes over a `Backend` interface (standalone store, or the Raft node).
- `cmd/loadgen`: closed-loop HTTP load generator (p50/p99/throughput).

## API

| Method | Path | Behaviour |
| --- | --- | --- |
| PUT | `/v1/keys/{key}?ttl=SECONDS` | Store the body. `ttl` optional (max 315360000 s). 204 on success; 400 bad ttl/body; 413 over 1 MiB. In a cluster: 204 only after a majority has committed it; a follower replies 307 to the leader; 503 + `Retry-After` if no leader/leadership lost. |
| GET | `/v1/keys/{key}` | 200 value or 404. In a cluster: linearizable, served by the leader (followers redirect). `?stale=true` reads the local replica of any node and may lag. |
| DELETE | `/v1/keys/{key}` | 204 or 404. |
| GET | `/healthz`, `/readyz`, `/metrics` | Liveness, readiness, counters. |

## Run it

Requirements: Go 1.22+, Docker.

```bash
# standalone
go run ./cmd/server                      # :8080

# 3-node cluster
docker compose up -d --build             # nodes on localhost:8081, 8082, 8083
curl -L -X PUT 'localhost:8082/v1/keys/greeting?ttl=300' -d hello   # follower redirects to leader (-L)
curl -L localhost:8083/v1/keys/greeting
docker compose stop n1                   # kill a node (try the leader); writes keep working
docker compose start n1                  # it rejoins and catches up
docker compose down -v
```

Cluster config (env): `NODE_ID`, `PEERS=id=raftHost:port=http://httpHost:port,...` (same list on every node), `ADDR`, `RAFT_BIND`, `DATA_DIR` (empty = in-memory, nothing survives a restart). Redirect URLs come from the `http://...` part of `PEERS`, so it must be reachable by clients.

The original Kubernetes manifests (`deploy/k8s`) still deploy the **standalone** store; they do not form a Raft cluster.

## Tests

```bash
go test ./...                    # fast checks anywhere
# with the race detector (needs cgo; on Windows without gcc use a Linux container):
docker run --rm -v "$PWD:/src" -w /src golang:1.22 sh scripts/check.sh   # gofmt + vet + race tests
```

`internal/cluster` runs real nodes (real Raft, on-disk log, real HTTP) with an in-memory transport so links can be cut. Clients write over HTTP and keep a ledger of writes that got `204`. Scenarios: kill the leader under load and restart it; partition a follower under load and heal; isolate the leader (it must refuse writes and linearizable reads); restart all nodes; rolling restart under load; lagging follower repaired by snapshot; TTL expiry on all replicas. After each, the tests assert that every acknowledged write is readable and present on every node and that all nodes hold identical data. They pass under `-race` (3 consecutive runs, `golang:1.22` container). CI runs gofmt, vet, race tests, the Docker build and `docker compose config`.

Crash model caveat: nodes are stopped cleanly and restarted from disk; power loss mid-fsync and disk corruption are not simulated.

## Benchmarks (local numbers only)

**Machine:** one laptop, Windows 11, Intel i5-1235U (12 threads), single SSD, loopback network, other desktop apps running. Everything (servers and load generator) shares that machine, so these are **not** production numbers and the load generator competes with the servers for CPU. Raft nodes fsync their log on every commit (BoltDB defaults), default Raft timeouts, 128-byte values, 1000-key space.

**Method:** `scripts/bench-local.ps1` builds the server and `cmd/loadgen`, starts real processes (standalone; 1-node Raft; 3-node Raft), warms up 2 s, then measures 10 s per workload with closed-loop clients over HTTP. Writes and linearizable reads target the leader; stale reads are spread across all nodes. Raw output per pass is in `bench/results/*.jsonl`. I ran the script **three complete times**; all three are shown because run-to-run variance on this laptop is large. The 23 Dec pass is also the only one with errors (75 failed requests in the 3-node 1-client write test) and a very slow 3-node phase; I did not determine why (a leader change or machine load are plausible, not verified), and I did not discard it. Two earlier attempts were deleted, not because of their results: one was interrupted by the laptop sleeping and one overlapped with another run.

**Timing caveat:** on Windows the clock used for per-request timing is coarse; sub-millisecond latencies are quantised (a p50 of `0.00` ms means "under the timer's resolution", not zero). Treat p50 figures near 0.5 ms as "about half a millisecond or less". Millisecond-scale numbers (Raft writes) are not materially affected.

Throughput in ops/s; latency p50 / p99 in ms. Pass A = 23 Dec 12:27, B = 24 Dec 13:49, C = 24 Dec 13:52.

| Workload (clients) | Standalone | 1-node Raft | 3-node Raft |
| --- | --- | --- | --- |
| PUT, c=1: ops/s | A 11775, B 1953, C 2195 | A 502, B 332, C 397 | A 73, B 155, C 132 |
| PUT, c=1: p50 / p99 | A 0.00/0.56, B 0.55/2.68, C 0.55/2.10 | A 1.62/9.08, B 2.34/17.79, C 1.97/18.18 | A 4.84/21.94, B 5.12/22.20, C 4.34/33.15 |
| PUT, c=16: ops/s | A 46413, B 15439, C 16223 | A 2994, B 2010, C 2405 | A 399, B 840, C 1168 |
| PUT, c=16: p50 / p99 | A 0.51/1.33, B 0.67/5.73, C 0.65/5.97 | A 5.06/11.29, B 6.01/32.65, C 4.92/29.68 | A 15.93/923.11, B 14.09/64.96, C 10.57/46.02 |
| GET (linearizable), c=16: ops/s | A 28783, B 21459, C 20280 | A 22476, B 10215, C 22295 | A 3446, B 15243, C 16870 |
| GET (linearizable), c=16: p50 / p99 | A 0.56/2.17, B 0.59/3.19, C 0.62/3.46 | A 0.58/2.68, B 1.03/8.26, C 0.59/2.66 | A 2.17/46.86, B 0.82/3.47, C 0.68/3.69 |
| GET `?stale=true`, c=16: ops/s | A 29451, B 20163, C 19968 | A 21192, B 17700, C 19709 | A 2830, B 20313, C 21120 |

Ranges across the three passes for 3-node Raft writes with 16 clients: 399–1168 ops/s, p50 10.6–15.9 ms. Using only passes B and C (no errors): 840–1168 ops/s, p50 10.6–14.1 ms, p99 46–65 ms. Quorum commit costs roughly 2× the 1-node write latency at 16 clients (p50 about 5–6 ms vs 10.6–14.1 ms in passes B/C) and cuts write throughput to about 42–49% of 1-node in those passes (the 23 Dec pass is much lower).

**In-process benchmark** (`go test -run xxx -bench ReplicatedPut -benchtime 5s -count 3 ./internal/cluster`, output in `bench/gobench.txt`): 96 parallel goroutines call the leader directly (no HTTP), real loopback-TCP Raft and fsync'd BoltDB log, Raft timeouts shortened for tests. Three runs each:

| | ns/op | p50 (ms) | p99 (ms) |
| --- | --- | --- | --- |
| 1 node | 82019, 72199, 64688 | 7.64, 6.60, 5.86 | 15.8, 14.6, 12.8 |
| 3 nodes | 114520, 85978, 88839 | 10.2, 7.86, 8.01 | 22.8, 15.6, 16.3 |

Reproduce: `powershell -File scripts/bench-local.ps1` and the `go test` command above. For compose, point `cmd/loadgen -discover -targets http://localhost:8081,...` at it (note Docker Desktop adds its own network overhead).

## Limitations

- Majority required: with 2 of 3 nodes down, writes and linearizable reads fail by design.
- A write that gets 503/times out may or may not have committed; no exactly-once client sessions (retried DELETE can report 404).
- `?stale=true` reads are not linearizable. TTL expiry uses each node's wall clock, so skew shows up in stale reads.
- Static membership; no auth or TLS on the API or Raft transport; every node stores all data (availability, not capacity).
- Snapshots are whole-map JSON, fine only for small datasets.
- Tests do not cover power loss, disk corruption or clock faults; benchmarks are single-laptop, noisy, and the load generator shares the machine.
- Not Jepsen-verified; consistency claims rest on the Raft library plus the scenario tests above.
