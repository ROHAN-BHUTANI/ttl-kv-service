# ttl-kv-service

A small key-value store with per-key TTL, in memory by default and optionally durable through a write-ahead log, written in Go, containerized with Docker and deployed to Kubernetes (3 replicas, probes, rolling updates, graceful shutdown).

I built it to practise the pieces a cloud backend service needs: a concurrency-safe core, an HTTP API, health and readiness signalling, a minimal container image and a Kubernetes deployment.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|HTTP| S[Service ttl-kv :80]
    S --> P1[Pod 1]
    S --> P2[Pod 2]
    S --> P3[Pod 3]
    subgraph Pod
      A[HTTP API] --> ST[Store: map + RWMutex + TTL]
      J[Janitor goroutine] --> ST
    end
```

- `internal/store`: map guarded by `sync.RWMutex`; values copied on read and write; TTL checked lazily on read plus a background janitor sweep; injectable clock for deterministic tests.
- `internal/api`: routes using Go 1.22 `ServeMux` patterns; 1 MiB value limit and a 64 KiB key limit; `/healthz` (liveness), `/readyz` (readiness), `/metrics` (expvar counters).
- `internal/wal`: the write-ahead log (record codec, writer with fsync policies, strict replay, directory lock). Optional; see "Persistence and crash recovery".
- `cmd/server`: timeouts on the HTTP server; on SIGTERM it flips readiness to failing, waits 3 s so the Service stops routing to the pod, then drains in-flight requests.

## API

| Method | Path | Behaviour |
| --- | --- | --- |
| PUT | `/v1/keys/{key}?ttl=SECONDS` | Store the request body. `ttl` optional; 0 or absent means no expiry; maximum 315360000 seconds (10 years). 204 on success; 400 for a non-integer, negative or too-large `ttl`, an unreadable body, or a key over 64 KiB; 413 if the value exceeds 1 MiB; 500 if the log refused the write (persistence only); 503 while the service is still recovering. |
| GET | `/v1/keys/{key}` | 200 with the value, or 404 if missing or expired. |
| DELETE | `/v1/keys/{key}` | 204, 404 if missing, 500 if the log refused the delete (persistence only). |
| GET | `/healthz`, `/readyz`, `/metrics` | Liveness, readiness (503 while recovering, draining, or after a permanent log failure), counters. |

```bash
curl -X PUT 'localhost:8080/v1/keys/greeting?ttl=30' -d 'hello'
curl localhost:8080/v1/keys/greeting
```

## Run it

Requirements: Go 1.22+, Docker. For Kubernetes: [kind](https://kind.sigs.k8s.io/) and kubectl.

```bash
make test        # go vet + tests with the race detector
make run         # run locally on :8080

make kind-up     # local 3-node cluster
make deploy      # build image, load into kind, apply manifests
make forward     # then curl localhost:8080
make kind-down
```

Useful checks once deployed:

```bash
kubectl get pods -o wide
kubectl rollout restart deployment/ttl-kv   # rolling update, zero unavailable
kubectl logs deploy/ttl-kv
```

## Persistence and crash recovery

Persistence is **off by default** (the service behaves exactly as before). Set `DATA_DIR` to enable a write-ahead log (WAL): every `PUT` and `DELETE` is appended to the log before it is applied to memory and before it is acknowledged, and the log is replayed on start.

### Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATA_DIR` | unset (persistence off) | Directory for the log (`wal.log`) and lock (`LOCK`). Created if missing. |
| `FSYNC_POLICY` | `always` | `always`, `interval` or `none`. See "Durability". |
| `FSYNC_INTERVAL` | `100ms` | Sync period for `interval`. Only valid with `FSYNC_POLICY=interval`. |
| `COMPACT_BYTES` | `64MiB` (`67108864`) | Log size that triggers compaction; `0` disables it. |
| `COMPACT_CHECK_INTERVAL` | `5s` | How often the trigger is checked. Invalid when `COMPACT_BYTES=0`. |
| `ADDR` | `:8080` | Listen address. |

Settings that would have no effect (for example `FSYNC_POLICY` without `DATA_DIR`) are rejected at start-up with exit code 2 rather than ignored, so a typo cannot silently run without the persistence you intended.

### Durability: what a successful response means

| `FSYNC_POLICY` | A `204` means | Can lose acknowledged writes on |
| --- | --- | --- |
| `always` | The record was written and `fsync` succeeded before the response. | Only a failure of the storage itself (or an `fsync` that lies). |
| `interval` | The record is in the operating system's buffers. It becomes durable at the next background sync (at most `FSYNC_INTERVAL` later). | Machine or OS crash: up to roughly one interval of acknowledged writes. A killed *process* loses nothing that reached the OS. |
| `none` | The record is in the operating system's buffers; the service never asks for a sync. | Machine or OS crash: whatever the OS had not yet flushed. |

**A failed write or sync has an uncertain outcome (this is not exactly-once).** If the record reached the file but its `fsync` failed, the service answers `500` and does not apply the change in memory, yet the record may still be on disk and will be replayed by the next start. A request that returned an error may therefore either be present or absent after a restart; only a `204` under `always` is a guarantee. Clients that must know should read the key back after the service has recovered, and retry idempotently. After any write or sync failure the log is permanently failed: every later write returns `500`, `/readyz` returns `503`, reads keep working from memory, and the process must be restarted (after fixing the cause) to recover from the log.

Expiry times are stored as absolute wall-clock times, so a key's deadline is not extended by a restart, and a key that expired while the service was down is not resurrected. This depends on the system clock being sane.

### Limits (consistent between the API and the log)

- Value: 1 MiB. Larger: `413` in every mode.
- Key: **64 KiB in every mode**, enforced with `400 {"error":"key too long (max 65536 bytes)"}` before the body is read. This is the largest key the log format can record, and it applies with persistence off as well so that enabling persistence never changes which requests are valid. **Compatibility note:** earlier versions had no key limit in memory mode (bounded only by Go's HTTP header limit of about 1 MiB), so clients using keys of 64 KiB or more now get `400`.

### Recovery on start

The service listens immediately (`/healthz` answers) but `/readyz` and the key endpoints answer `503` until recovery has finished. Recovery replays `wal.log` in order, then:

- **New or empty log, or only part of the header:** initialised (file and directory synced).
- **Incomplete final write** (a crash during an append): a final record cut short by the end of the file, consistent with an interrupted append, or an all-zero tail no longer than one maximum-size record, is removed, the file is synced, and a warning with the offset is logged. Earlier records are kept.
- **Anything else is corruption and is never repaired:** a bad checksum (including on the *last* record when it is complete), damage in the middle, an unknown header or version, zeros followed by data, an oversized zero run. The service refuses to start (exit code 1), logs the byte offset, never becomes ready, and leaves the file exactly as found so you can inspect it. Restore from a backup or truncate deliberately after looking; the service will not guess.
- **`wal.log.tmp` present** (an interrupted compaction): deleted, never replayed — **unless `wal.log` is missing**, in which case the service refuses to start (it might be the only copy). Inspect both files.

### Locking

One process owns a data directory at a time: `Open` takes an exclusive lock on `DATA_DIR/LOCK` (`flock` on Linux, macOS and the BSDs; `LockFileEx` on Windows). The OS releases it when the process dies, so a crash never leaves a stale lock. A second process fails to start with "directory is locked by another process" (exit 1). On any other platform the service fails closed (persistence cannot be enabled). Do not put `DATA_DIR` on a network file system without checking that it honours these locks and `fsync`. Replicas must each have their own directory; this repository does not ship a StatefulSet or volume for that (the provided Deployment remains in-memory).

### Compaction

Without compaction the log grows with every write. Compaction rewrites it as one record per live key:

1. Under the write lock, copy the live (unexpired) entries (absolute expiry preserved).
2. Write them to `wal.log.tmp` and `fsync` it.
3. Close the old log, atomically rename the new file over `wal.log` (on Windows with write-through), sync the directory (not possible on Windows).
4. Reopen the log and continue.

A crash at any point leaves either the old log or the new log at `wal.log`, and both replay to the same state; a leftover `.tmp` is discarded on start. Compaction runs when the log is at least `max(COMPACT_BYTES, 2 × its size right after the last compaction)`; the doubling term stops a store whose live data alone exceeds `COMPACT_BYTES` from compacting continuously. It needs disk space roughly equal to the live data while it runs.

**Trade-off: writers are paused for the duration of a compaction** (readers are not). The pause grows with the amount of live data; measurements are in "Performance". A segmented design that avoids the pause is possible but is a much larger recovery surface and was not built. If a rename or reopen fails, the service falls back to the log at `wal.log` and keeps going; if no writer can be restored the log is marked failed (`/readyz` `503`). The full design, every crash point, the platform behaviour of rename and directory sync, and the review findings are in [docs/compaction.md](docs/compaction.md).

### Operations

| Symptom | Meaning | What to do |
| --- | --- | --- |
| Exit code 2 at start | Invalid configuration (message names the variable) | Fix the environment. |
| Exit code 1, "corrupt log at byte offset N" | The log is damaged beyond an interrupted append | Do not delete it. Inspect around offset N, restore a backup, or truncate deliberately. |
| Exit code 1, "directory is locked by another process" | Another process owns `DATA_DIR` | Stop it, or use another directory. |
| Exit code 1, "missing but … exists" | `wal.log.tmp` without `wal.log` | Inspect both; if `wal.log.tmp` is complete, rename it to `wal.log` yourself. |
| `/readyz` 503 after running fine | A write or sync failed (disk full, I/O error), or a compaction could not restore the log | Fix the disk, restart the process; recovery replays the log. In-flight failed writes are uncertain (see Durability). |
| Log line "log compaction failed" | A compaction failed but the log is intact | Usually disk space or a file locked by antivirus/indexing on Windows. It retries every `COMPACT_CHECK_INTERVAL` (no back-off yet). |
| Slow writes at regular intervals | A compaction is pausing writers | Raise `COMPACT_BYTES`, or accept the pause. |

## Performance

**Read this first.** These numbers come from one Windows laptop (below), from benchmarks repeated 8 times, and they vary a lot between repeats (the coefficient of variation, CV, is shown). They are evidence about the *shape* of the trade-offs, not a capacity figure, and they will differ on Linux, on servers and on other disks. Do not quote them as the service's throughput.

**Environment:** Windows 11 Home, Intel Core i5-1235U (10 cores / 12 threads), 16 GB RAM, WDC SN530 NVMe SSD (laptop), "Balanced" power plan, Go 1.27.3, NTFS, with other desktop software running. Each cell is the mean of 8 runs of `-benchtime 2s`. The workload is `Set` overwriting 200 keys round-robin with 128-byte values; no reads. Latency is measured per call with the Windows performance counter (Go's own clock ticks too coarsely there).

Reproduce (on your own machine, and prefer Linux/server hardware):

```bash
go test ./internal/store -run '^$' -bench . -benchtime 2s -count 8 | tee bench.txt
python scripts/bench_summary.py bench.txt     # mean, stdev, CV, min, max per metric
```

### Sync policy and compaction (`Set`, Windows/NVMe laptop)

| policy | compaction | writers | sets/s (mean) | CV | p50 | p99 | compactions per 2 s run |
| --- | --- | --- | --- | --- | --- | --- | --- |
| always | off | 1 | 1,276 | 32% | 0.52 ms | 10.9 ms | 0 |
| always | off | 8 | 1,253 | 17% | 5.2 ms | 26 ms | 0 |
| always | 64 KiB | 1 | 1,297 | 10% | 0.58 ms | 4.4 ms | 19 |
| always | 4 MiB | 1 | 1,443 | 13% | 0.49 ms | 4.3 ms | 0 |
| interval (10 ms) | off | 1 | 228,136 | 8% | 2.3 µs | 12 µs | 0 |
| interval (10 ms) | off | 8 | 119,108 | 21% | 6.0 µs | 784 µs | 0 |
| interval (10 ms) | 64 KiB | 1 | 47,483 | 12% | 2.9 µs | 18 µs | 136 |
| interval (10 ms) | 4 MiB | 1 | 89,732 | 7% | 7.3 µs | 33 µs | 9 |
| none | off | 1 | 117,089 | 6% | 7.0 µs | 26 µs | 0 |
| none | off | 8 | 85,066 | 13% | 7.7 µs | 1.1 ms | 0 |
| none | 64 KiB | 1 | 18,965 | 6% | 7.3 µs | 67 µs | 89 |
| none | 4 MiB | 1 | 195,219 | 53% | 4.9 µs | 17 µs | 20 |

Allocations are the same in every configuration: about 170–190 bytes and 5 allocations per `Set` (compaction-heavy runs show more bytes per operation because the compactor's work is counted too). The 64 KiB threshold is deliberately aggressive (a compaction every few hundred writes) to expose the cost; 4 MiB is closer to a real setting. Full per-metric spread, including maximum latency, is in the raw summary (`scripts/bench_summary.py`).

What the data supports, and what it does not:

- `always` is bounded by `fsync`: about 1,300 writes/s here, roughly two orders of magnitude below `interval`/`none`. That is the price of the durability guarantee on this disk.
- With `always`, eight concurrent writers get **no more throughput** than one (1,253 vs 1,276/s) and a 10× higher median latency (5.2 ms vs 0.52 ms): writes queue behind one `fsync` each. This is the evidence relevant to group commit (below).
- Aggressive compaction (a compaction every few hundred writes) cuts `interval`/`none` throughput several-fold. A 4 MiB threshold costs much less, but the 4 MiB `none` row has a CV of 53%, and it even measured *faster* than compaction off; do not read anything into that difference. One unproven explanation is that, without compaction, the log file keeps growing for the whole run; I did not test it.
- Tail latency (p99, max) is noisy everywhere: 4 MiB `always` shows a maximum of ~26 ms and `none`/`off` 8-writer runs show ~100 ms spikes. Windows scheduling and the SSD are likely contributors; not investigated.

### Writer pause during compaction

Writers (not readers) are blocked while a compaction runs: it copies the live set, writes and `fsync`s a new file, renames it, and reopens. `BenchmarkCompact` measures one compaction on the same machine (8 runs):

| live data | compaction time = writer pause | spread |
| --- | --- | --- |
| 1.6 MiB (10,000 keys) | 21 ms mean | 20–25 ms |
| 15.7 MiB (100,000 keys) | 56 ms mean | 45–78 ms |

An earlier one-off harness on the same machine measured 42–52 ms at 1.6 MiB, 190–270 ms at 15.7 MiB and about 0.4 s at 79 MiB (500,000 keys). The two measurements of the same sizes disagree by several times, so treat the pause as an order of magnitude that grows roughly with the live data, dominated by the file write and `fsync`s, and measure on your hardware before relying on it. The HTTP server's write timeout is 10 s, so a pause that long would fail requests; nothing at the sizes above comes close.

### Why group commit is deferred

Group commit (batching several concurrent writers behind one `fsync`) is the standard fix for the `always` scaling result above. It was **not** implemented because:

- It changes the failure semantics: one failed `fsync` would fail a whole batch of acknowledged-pending writes, multiplying the "uncertain outcome" cases already documented.
- It interacts with the guarantee that log order equals apply order, and with compaction, which currently relies on a single write lock; the combination needs its own design and crash tests.
- No workload requiring more than roughly a thousand durable writes per second per node has been identified, and `FSYNC_POLICY=interval` already offers a throughput option with a bounded loss window.

What would justify it: a real workload with concurrent durable writes whose latency or rate objective is missed under `always` on the *target* storage (cloud block devices often have 1–5 ms `fsync`, i.e. a few hundred writes/s without batching), and a prototype that shows a multi-fold gain at an acceptable p99, with fault-injection tests for batch failure. Until then it is unproven complexity.


### Platform support and what has actually been verified

Verification status of the persistence code, by what was **executed** (compiling is not verification):

| | Windows 11 | Linux (Docker, WSL2 VM, Go 1.27) | macOS |
| --- | --- | --- | --- |
| `go vet ./...`, gofmt | clean | clean | `go vet` only (cross-compile) |
| Full suite | 236 pass, 2 skip; repeated at `-cpu 1,4,12` x2 | 237 pass, 1 skip; repeated x5 and at `-cpu 1,2,4` x2 | **not run** |
| Race detector | **not run** (no C compiler) | clean: all packages x1 (0 data races reported), internal x3 | **not run** |
| Directory lock, recovery, compaction, crash tests (real-process kill) | run | run (also 297 focused test runs, x3) | **not run** |
| Directory fsync | impossible (no-op) | executed, but in a VM; not a power-loss test | **not run** |
| SIGTERM shutdown test | skipped (cannot signal a child) | run | **not run** |
| Benchmarks | run (numbers above) | not collected | not collected |

The skips are the SIGTERM test (Windows only) and a test helper that only runs as a child process (both OSes). Complete logs with exit codes were captured for these runs; a GitHub Actions matrix that would execute the suite on macOS (and on Go 1.22, the version in `go.mod` and CI) after a push is proposed in [docs/proposed-ci-matrix.yml](docs/proposed-ci-matrix.yml); it has not been run.

- macOS has only been type-checked (`go vet`, test binary compiles); its `flock` and directory-sync paths share code with Linux but nothing was run there. Note that on macOS `fsync` does not by itself flush the drive cache; Go's `File.Sync` issues `F_FULLFSYNC`, which this project relies on but has not exercised.
- No test here simulates a power loss. Process-kill tests prove recovery from a crashed *process*; they say nothing about data the OS had accepted but not written to the device. Durability across power loss rests on `fsync` working on your storage.
- Windows cannot `fsync` a directory. The first creation of the log relies on NTFS journaling, and compaction's rename uses `MOVEFILE_WRITE_THROUGH` as a compensation that is not verified across a power loss.
- Any platform other than Windows, Linux, macOS and the BSDs: persistence refuses to start (no lock implementation).
- The CI workflow runs the suite with the race detector on Linux; it has not been run for this branch (nothing has been pushed).


## Design decisions and known limits

- **Replicas do not share data.** Each pod has its own in-memory map, so a key written through the Service may be missing on the next request if it hits another pod. This is deliberate for a first version; it shows why stateful services need replication or sharding.
- **Lazy plus periodic expiry** keeps reads cheap and bounds memory without a timer per key.
- **Single global lock.** Simple and correct under the race detector; sharding the map would reduce contention under heavy writes.
- **Persistence is optional.** Without `DATA_DIR` a restart clears all data. With it, see the sections above for what is and is not guaranteed.
- **Compaction pauses writers** (see "Writer pause during compaction").
- **No group commit:** under `FSYNC_POLICY=always` concurrent writers do not add throughput (see "Why group commit is deferred").

## Next steps

1. Consistent-hash routing so a key always lands on the same pod (StatefulSet plus headless Service).
2. Replication with a leader and followers, or a simple Raft implementation.
3. Sharded locks plus a benchmark comparing throughput.
4. Prometheus-format metrics and a Horizontal Pod Autoscaler.
