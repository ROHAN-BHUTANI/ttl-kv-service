# Log compaction: design and review

Status: variant A' (below) is accepted **provisionally**, not frozen as the final production design.

## The problem and the choice

A write-ahead log grows with every write. To bound it, the log is rewritten as one record per live key. The hard
part is that writes keep arriving while that happens: "snapshot, then truncate" loses everything written between
the two steps. Two designs were considered:

| | A' (implemented) | B (segments + snapshot, not built) |
|---|---|---|
| Method | Under the write mutex: write live entries to `wal.log.tmp`, fsync, close the old writer, atomically rename over `wal.log`, sync the directory, reopen | Roll to a new segment, snapshot older state in the background, delete old segments |
| Writers | **Blocked for the duration** | Not blocked for long |
| Readers | Never blocked (memory read lock only) | Not blocked |
| Recovery logic | None new: `wal.log` is always a complete old or new log | Segment ordering, snapshot/segment consistency, multi-file recovery |

A' trades a writer pause for a much smaller recovery surface. Measured pauses are in the README ("Writer pause
during compaction"); if they matter for a real data size, B is the follow-up rather than a patch to A'.

## Mechanism (all under the write mutex `wmu`; readers are never blocked)

1. Refuse if the log writer has already failed (compaction never "heals" a failed writer).
2. Copy live, unexpired entries (absolute expiry preserved).
3. Remove any stale `wal.log.tmp`; write header + one Set record per entry; fsync; close.
4. Close the old writer (Windows cannot replace an open file; it also performs the final sync for `interval`).
5. Atomically rename `wal.log.tmp` over `wal.log` (`wal.Rename`); fsync the directory.
6. Reopen `wal.log`, verify it is the file that was written (size), swap in a new writer.

Trigger: `size >= max(COMPACT_BYTES, 2 x size right after the last compaction)`; `0` disables.

## Every crash point

State on disk after each step, and what recovery does. "Old" and "new" are both complete logs holding every
acknowledged operation: no append is acknowledged between the snapshot and the reopen.

| Crash after | `wal.log` | `wal.log.tmp` | Recovery | Acknowledged ops |
|---|---|---|---|---|
| (before step 3) | old | none | normal replay | all present |
| tmp created / partly written / written / synced | old | stale (empty, partial or complete) | `Open` deletes it (lock already held), replays the old log | all present |
| old writer closed | old | complete | same | all present |
| renamed (directory not yet synced) | new (or old, if a power loss reverts the rename) | none (or complete) | replays whichever is at `wal.log`; a leftover tmp is deleted | all present: both files hold every acknowledged op |
| directory synced / reopened | new | none | normal replay | all present |
| after the first new append | new | none | normal replay | present, because the rename was made durable *before* any append was accepted |

Each row except the power-loss variants is captured by an in-process test that snapshots the directory at every
step and recovers it (`TestACrashAtEveryStepOfACompactionRecoversTheSameState`), and by real-process `kill`
tests, including 14 kills per run made the moment the temporary file appears.

Abnormal state, refused rather than repaired: `wal.log` **missing** while `wal.log.tmp` exists. This code cannot
produce it, and the temp file might be the only copy, so `Open` returns `ErrMissingLog` and deletes nothing.

Failures without a crash:

| Failure | Result |
|---|---|
| creating, writing, syncing or closing the temp file | temp removed, old log untouched, writer unaffected; error returned |
| closing the old writer | log marked permanently failed (the old file's final state is unknown); `/readyz` 503 |
| rename | temp removed; whatever is at `wal.log` is reopened and the service continues (old log intact) |
| directory sync after the rename | new log in place; reopened and the service continues; error returned |
| reopen, or a reopened file that is too short or not the size written | log marked permanently failed; `/readyz` 503; reads continue, writes refused |

## Platform behaviour of rename and directory sync

| | Linux | macOS | Windows |
|---|---|---|---|
| Replace | `rename(2)`: atomic | `rename(2)`: atomic | `MoveFileExW(REPLACE_EXISTING \| WRITE_THROUGH)` via `wal.Rename`. Replacement is by the file system; Microsoft does not document it as crash-atomic, so this is unverified |
| Directory fsync | `fsync` on the directory | `fsync` on the directory; Go's `File.Sync` issues `F_FULLFSYNC` | **not possible**: `SyncDir` only checks the path. Write-through on the rename is the compensation |
| Executed in this project | Yes (Docker, in a VM) | **No** | Yes |
| Power-loss tested | No | No | No |

## Review findings

- **F1 (fixed in 695e75f).** On Windows the rename had no write-through and there is no directory fsync, so after a
  power loss `wal.log` could revert to the old file while writes acknowledged afterwards were in the new one. Now
  `MOVEFILE_WRITE_THROUGH`. Unverified across a power loss.
- **F2 (fixed in 695e75f).** `Open` used to delete a stray temp file and start empty if `wal.log` was missing; it
  now refuses.
- **F3 (open).** No back-off: a compaction that keeps failing (disk full, antivirus holding a file on Windows) is
  retried every `COMPACT_CHECK_INTERVAL`, rewriting the snapshot each time. Proposed: capped exponential back-off.
- **F4 (open, inherent to A').** The writer pause grows with live data.
- **F5 (open).** Failure paths (rename or reopen failing) are covered in-process with fault injection, not with a
  real process, which offers no way to inject them.
- Serialisation: `Set`, `Delete`, `Compact` and `Close` all take `wmu`; the writer pointer changes only under it and
  `Err` (readiness) is lock-free. Tested with concurrent writers and compactions and by holding a compaction
  mid-way while a write waits; the race detector was run on Linux.
- Thrash: with live data larger than `COMPACT_BYTES` the doubling rule spaces compactions at least one live set of
  writes apart (tested). A tiny `COMPACT_BYTES` can still compact as often as every check interval.
