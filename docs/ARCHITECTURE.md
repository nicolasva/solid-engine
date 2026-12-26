# Architecture

SolidEngine is a job engine, not a queue library on top of a generic store. The job lifecycle (ready, scheduled, claimed, done, failed), leases, fencing tokens, deduplication and retries are implemented inside the engine, and each shard is the **single mutable owner** of its state.

## Overview

```mermaid
flowchart LR
    C["Clients (SDKs, SolidJobs adapters)"] -->|"binary protocol: Unix socket / TCP (+AUTH)"| N["Network layer<br/>reader + writer per connection<br/>(optional epoll reactor, Linux)"]
    N -->|"commands routed by<br/>shard_for(channel, partition key)"| R{{"Router"}}
    R --> S0["Shard 0<br/>thread + state<br/>jobs, leases, fencing"]
    R --> S1["Shard 1<br/>thread + state"]
    R --> S2["Shard N<br/>thread + state"]
    S0 -->|"batch of records"| W0["WAL writer 0<br/>(balanced, strict)"]
    S1 --> W1["WAL writer 1"]
    S2 --> W2["WAL writer N"]
    W0 --> D0[("shard-0/<br/>WAL segments + snapshots")]
    W1 --> D1[("shard-1/")]
    W2 --> D2[("shard-N/")]
    S0 -. "responses (released after fsync in strict)" .-> N
```

Shared-nothing means: no lock on the shard's internal state, no cross-shard transaction. Other threads send commands to a shard through its mailbox; only the shard thread mutates its state.

## Components

| Crate | Role |
|---|---|
| `solid-engine-core` | Job model, shard state machine (leases, fencing, retries, deduplication), configuration, records, channel naming, partitions |
| `solid-engine-protocol` | Binary wire protocol (frames, message types, error codes) |
| `solid-engine-storage` | Per-shard storage: recovery (last valid snapshot, then WAL replay), coordination of the WAL and of snapshot publication, WAL disk-capacity accounting, channel registry, incarnation, activation of the partitions |
| `solid-engine-server` | Engine runtime (shard threads, WAL writers), TCP/Unix network layer, optional reactor, `solid-engine-server` binary |
| `solid-wal` | Write-ahead log: record framing and checksum, segments, strict reader, writer, rotation, group commit, directory sync |
| `solid-snapshot` | Snapshot files: format and checksum, writer, strict reader, atomic publication, retention |
| `solid-spsc` | Bounded single-producer / single-consumer lane (experimental fast path, enabled by `SOLID_ENGINE_SPSC`) |
| `solid-mpsc` | Bounded multi-producer / single-consumer mailbox of the shards owned by a reactor (direct mode) |

Dependencies: `solid-engine-protocol` and `solid-engine-storage` use `solid-engine-core`; `solid-engine-storage` also uses `solid-wal` and `solid-snapshot` (which itself uses `solid-wal`); `solid-engine-server` uses `solid-engine-core`, `solid-engine-protocol`, `solid-engine-storage`, `solid-spsc` and `solid-mpsc`. `solid-wal`, `solid-snapshot`, `solid-spsc` and `solid-mpsc` know nothing of jobs: the record and state encodings and the recovery policy stay in `solid-engine-core` and `solid-engine-storage`.

Outside `crates/`: `tests/` (cross-crate tests of the persistent formats), `benches/` (micro-benchmarks of the WAL and of the queues, `cargo bench -p solid-engine-benches`), `fuzz/` (fuzz targets of the WAL, snapshot and protocol parsers), `qualification/` (long campaigns that drive released servers from the outside: crashes, power cuts, stress, compatibility, performance) and `docs/`.

## Request path

1. **Network layer**: a reader decodes frames (64 KiB buffered), a writer coalesces every ready response into one `write`. Responses are matched to requests by `request_id`, so a connection can pipeline many requests. The output queue of each connection is bounded in both number of responses and bytes (see [CONFIGURATION.md](CONFIGURATION.md)).
2. **Routing**: a command is routed to a shard by `shard_for(channel_id, partition_key, shard_count)`. Batches (`PushBatch`, `ClaimBatch`, `AckBatch`) are split per shard and sent as one command per shard. In a data directory divided into partitions, the same hash gives a partition, and the partition gives the shard, which is the same one: no partition moves in this version ([PARTITIONS.md](PARTITIONS.md)).
3. **Shard**: applies the command in memory, produces WAL records, and hands them to its WAL writer in a batch.
4. **WAL writer** (`balanced`, `strict`): one thread per shard writes frames sequentially and synchronises. In `strict`, responses travel with the batch and are released after the `fsync` (group commit).
5. **Response**: encoded on the writer thread (default) and written to the socket.

## Job lifecycle guarantees

- **At-least-once delivery.** A claimed job has a lease; the job becomes available again when its lease expires or when the server restarts. Closing a connection releases nothing: its jobs wait for the end of their leases.
- **Fencing.** Each reservation carries a fencing token; an `Ack` is validated on `job_id`, `reservation_id` and token, so a stale worker cannot acknowledge a job re-claimed by another.
- **Deduplication by `job_id`** inside the owning shard (see [PROTOCOL.md](PROTOCOL.md) for the exact replay conditions).
- **Restart.** Leases of the previous incarnation are durably invalidated before any new reservation is granted.

## Durability

Three modes (`memory`, `balanced`, `strict`) with explicit contracts, including the rule that a **claim is durable before it is answered** in `balanced` and `strict`. See [DURABILITY.md](DURABILITY.md).

## Hyperlane

Hyperlane is a credit-based push subscription: the server dispatches jobs to a subscribed connection up to the credits granted by the client, without one `ClaimBatch` round trip per batch. See [PROTOCOL.md](PROTOCOL.md).

## Execution models

- **Default (all platforms)**: one OS thread per shard (`shard-N`), plus one reader and one writer thread per connection, plus one WAL writer thread per shard in `balanced`/`strict`.
- **Reactor (experimental, Linux, off by default)**: `SOLID_ENGINE_REACTORS=N` multiplexes connections on N epoll threads; with `SOLID_ENGINE_REACTOR_DIRECT=1` a reactor owns its shard. No measured gain over the default thread path so far (see [BENCHMARK_HISTORY.md](BENCHMARK_HISTORY.md)).

## Where to go next

| Topic | Document |
|---|---|
| Mode contracts, recovery, failure semantics | [DURABILITY.md](DURABILITY.md) |
| Wire protocol, batches, Hyperlane | [PROTOCOL.md](PROTOCOL.md) |
| Options and environment variables | [CONFIGURATION.md](CONFIGURATION.md) |
| Partitions of a data directory | [PARTITIONS.md](PARTITIONS.md) |
| Memory footprint and retention | [MEMORY.md](MEMORY.md) |
| Current benchmarks | [BENCHMARKS.md](BENCHMARKS.md) |
| Qualification and known reserves | [VALIDATION.md](VALIDATION.md) |
| Authentication and TLS | [../SECURITY.md](../SECURITY.md) |
| SolidJobs integration | [MIGRATION.md](MIGRATION.md) |
