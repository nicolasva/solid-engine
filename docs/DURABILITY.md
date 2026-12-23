# Durability

Each shard owns its WAL. In `balanced` and `strict`, one dedicated thread per shard writes and synchronises it: the shard thread never waits for the disk itself.

## Modes and contracts

| Mode | When a response is sent | Possible loss after a crash |
|---|---|---|
| `memory` | after the in-memory mutation | everything |
| `balanced` | **Claim, ClaimBatch, ClaimDispatch (Hyperlane)**: after the `fsync` that covers the reservation record (AD-4). **All other operations** (push, ack, ...): after the mutation, **before** the `fsync` (periodic `fsync` every `sync_interval_ms`) | confirmed non-claim operations since the last `fsync` |
| `strict` | every mutation: after the `fsync` of the batch containing it (group commit) | no confirmed operation |

### AD-4: reservations are durable before they are answered

In `balanced` and `strict`, a reservation is usable only after the synchronisation that covers its record. A shard batch that contains a `Claim` record is therefore committed (group commit) before any response of that batch is released; other `balanced` batches keep the asynchronous append. Consequences:

- a worker never holds a lease/fencing token that a crash can erase;
- `balanced` claim throughput is bounded by the cost of a durable sync (about 3.5–4 ms for `F_FULLFSYNC` on macOS), see [BENCHMARKS.md](BENCHMARKS.md);
- benchmarks of `balanced` taken before commit `ddd32b7` are obsolete (see [BENCHMARK_HISTORY.md](BENCHMARK_HISTORY.md)).

### Detailed contract

| | `strict` | `balanced` |
|---|---|---|
| Response timing | after the batch `fsync` | claims: after the `fsync`; other operations: after the write to the writer queue, **before** the `fsync` |
| Lost acknowledgement after a process crash (SIGKILL) | not observed (no lost ACK in the campaigns) | **possible for non-claim operations**: any confirmed operation not yet on disk. Campaigns observed losses of a few dozen to a few hundred ACKs, all on records absent from the disk |
| Loss window | no confirmed operation loss is expected after a successful `fsync`, subject to what the file system and hardware actually guarantee | the amount of confirmed data that can be lost depends on the sync delay, the load and the writer lag; `sync_interval_ms` is **not** a guaranteed loss bound |
| Corruption | CRC32 per frame; no corruption or sequence break detected in the campaigns | same |

The `strict` contract relies on operating-system and hardware semantics; see "Limits".

## Persistence architecture

- **Shards**: each shard owns its state, its thread (`shard-N`) and its WAL (`<data_dir>/shard-N/`). It applies commands in memory and journals the mutations.
- **WAL writer** (`balanced`, `strict`): one thread per shard receives record batches, writes them sequentially (frame = 32-byte header + payload + 4-byte CRC32) and synchronises. In `strict`, responses travel with the batch and are released after the `fsync`.
- **Snapshots**: every `snapshot_every_records` records the shard encodes its state; the writer publishes it atomically (`.tmp` file, `sync_all`, `rename`, directory sync) and then removes the WAL segments that became useless.
- **Recovery** (`recover_shard`):
  1. removes `.tmp` files;
  2. loads the most recent valid snapshot (a corrupted snapshot is tolerated only if the remaining WAL covers the required history);
  3. replays the WAL after the snapshot sequence;
  4. **refuses to start** on any doubtful tail or anomaly (see below);
  5. durably invalidates the reservations (leases) of the previous incarnation before any new reservation: a job reserved before the crash becomes available again (at-least-once delivery).

### Torn or doubtful WAL tail (decision Q-C10, option A)

SolidEngine does **not** repair a doubtful WAL tail automatically. An incomplete record, a short record header, a wrong CRC (including on the last record) or a truncated segment header makes recovery fail with an explicit `Corrupt` error: startup is refused and the WAL is left byte for byte intact so that the operator can inspect it. The reason is that a torn tail and a corrupted tail that hides a confirmed record cannot be told apart safely. Other anomalies (sequence gap, corrupted older segment, invalid snapshot with no alternative) are also `Corrupt`.

Test: `doubtful_tail_is_refused_and_bytes_are_preserved` in `crates/solid-engine-storage/src/tests.rs`.

The channel registry has its own rule: an incomplete body at the end of the file is a never-confirmed tail (publication follows the sync), whereas a complete record or header with an invalid CRC is refused as corruption.

> The earlier fault campaign B1 (below) was run before this decision and described a tail truncation by recovery. Its figures are kept as history; with Q-C10 the same situations are refused instead of repaired. `c2_b1_partial_wal` no longer passes as written (see the reserves in [VALIDATION.md](VALIDATION.md#known-reserves)); an adapted re-run refused the partial tail with the WAL left intact in 12/12 scenarios.

## Unknown result after a persistence error

When a WAL write or `fsync` fails, the shard enters **fail-stop**: every command it receives afterwards is refused with `Internal`, it no longer expires leases nor mutates its state, until restart (other shards stay available). An `Internal` response caused by a persistence failure must be read as an **unknown result**, not as a cancellation. The operation may:

- not have been journaled;
- have been partially written without forming a valid record;
- have been fully journaled and reappear after restart although the client received an error.

A client must check the state (`GetJob`) or replay the operation idempotently (same `job_id`, same channel and partition key, see [PROTOCOL.md](PROTOCOL.md)) before considering it failed. A failed shard does not publish a snapshot containing unjournaled mutations (tests B1/B2). Other possible causes of `Internal` do not carry this guarantee.

In `balanced`, non-claim ACKs precede the write: acknowledged operations can be lost if the writer fails late, and pushes can still be accepted between the writer failure and its detection (late-detection window). Experimental measurements (B2 tests, delayed writer with 60 KB payloads): 18 to 60 acknowledged jobs lost, 1 to 19 pushes accepted after injection. These are not upper bounds.

### Fault campaigns C2-F case B (engine unchanged, tests ignored by default: `c2_b1_partial_wal`, `c2_b2_snapshot_failstop`)

- **B1**, ENOSPC on tmpfs, 12 `strict` scenarios: partial write actually produced in 12/12; 0 confirmed job lost, 0 duplicate, 0 sequence gap; valid prefix kept, second restart identical; jobs refused but present after restart in 7 of 12 scenarios.
- **B2**, `INJECT_IO_ERROR` with and without `SOLID_ENGINE_SNAPSHOT_WORKER=1`, `strict` and `balanced`: no never-journaled job became durable (16/16 runs).
- **Not demonstrated**: zero bytes written and complete record without confirmation (pure B1.1, B1.3, tmpfs writing by pages); the `SnapDone` / WAL failure order of B2.3 is only observed through timing; B2.2 in `strict` without worker never had a snapshot in flight; no partial append in B2; no snapshot fault combined with a WAL failure; a single shard. The window between in-memory mutation and failure detection is not removed: within the tested scope it only produces unknown results.

## Recovery time (RTO): what was measured

These values are **state reconstruction times after SIGKILL in test benches**, not a guaranteed RTO. A production RTO also includes failure detection, process restart and return to service, none of which is measured here.

| Bench | Data | Observed recovery time |
|---|---|---|
| E4, SIGKILL, 16-byte payloads | a few hundred to a few thousand records per shard | 5 to 6 ms |
| SIGKILL, 32 and 64 KB payloads | a few tens of MB of WAL in total | 10 to 40 ms |
| Performance bench, snapshots ≈ 23–25 MB in total, 2 shards | snapshot + WAL of a few hundred to a few thousand records | ≈ 58 to 64 ms |

Environment: Linux (Docker Desktop, 6 CPUs allocated, overlayfs), 2 shards, a single seed for the SIGKILL campaigns. Recovery time grows with snapshot and WAL size; it must not be extrapolated to multi-GB volumes.

## Limits

- **SIGKILL is not a power cut.** The campaigns kill the process; the kernel keeps the writes already handed to the page cache. No power-loss test has been run.
- **`fsync` semantics**: the WAL uses `File::sync_data`, snapshots use `sync_all`. With the Rust 1.97.1 standard library they call `fsync`/`fdatasync` on Linux and **`fcntl(F_FULLFSYNC)` on macOS** (checked in that `std` version's sources). Real durability then depends on the file system, the disk write cache and virtualisation.
- **Linux campaigns ran on Docker Desktop** (overlayfs, 12 vCPU VM), not on native Linux nor on production storage.
- One seed per configuration for the large-payload campaigns; a green CI run does not demonstrate the statistical stability of durability tests on shared runners.
- Latencies measure the ACK, not persistence. Bench throughputs are not guarantees.
- In `balanced`, I/O errors are detected asynchronously; a few responses can be sent before detection.
- WAL back-pressure and its limits: see [CONFIGURATION.md](CONFIGURATION.md).

Qualification campaigns and their reserves: [VALIDATION.md](VALIDATION.md).
