# SolidEngine

A high-performance, shared-nothing job engine written in Rust.

SolidEngine is a specialised engine for job scheduling, storage and distribution, built around independent shard ownership, bounded resources and explicit durability guarantees. Unlike a conventional Redis-backed job queue, it implements the job lifecycle (ready, scheduled, claimed, done, failed), leases, fencing tokens, deduplication and retries **inside the engine**.

It is the storage and scheduling core of the SolidJobs ecosystem (SolidJobs, SolidTrace, and later SolidWorkflow and SolidAI).

## Core features

- Shared-nothing, multi-shard architecture: one thread and one mutable owner per shard
- At-least-once delivery with leases and fencing tokens
- Batch operations (`PushBatch`, `ClaimBatch`, `AckBatch`) with end-to-end pipelining
- Hyperlane: credit-based job streaming
- Write-ahead log, snapshots, group commit and crash recovery
- Three durability modes: `memory`, `balanced`, `strict`
- Binary protocol over Unix sockets and TCP, with AUTH; TLS through an external terminator
- Bounded resources: per-connection backpressure in responses and bytes, retention windows
- Fault injection and Loom models for the concurrency-critical parts, fuzz targets for the on-disk and wire parsers

## Architecture

```mermaid
flowchart LR
    C["Clients"] -->|"binary protocol<br/>Unix socket / TCP"| N["Network layer"]
    N -->|"shard_for(channel, partition key)"| R{{"Router"}}
    R --> S0["Shard 0<br/>thread + state"]
    R --> S1["Shard 1<br/>thread + state"]
    R --> S2["Shard N<br/>thread + state"]
    S0 --> W0["WAL writer 0"] --> D0[("shard-0")]
    S1 --> W1["WAL writer 1"] --> D1[("shard-1")]
    S2 --> W2["WAL writer N"] --> D2[("shard-N")]
```

Only a shard's own thread mutates its state. Other threads send it commands. There is no cross-shard transaction. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Repository layout

```text
crates/
  solid-engine-core/      job model, shard state machine, configuration, records
  solid-engine-protocol/  binary wire protocol
  solid-engine-storage/   per-shard storage: recovery, WAL and snapshot coordination, disk capacity
  solid-engine-server/    engine runtime, network layer, server binary
  solid-wal/              write-ahead log (segments, records, group commit, directory sync)
  solid-snapshot/         snapshot files (format, atomic publication, retention)
  solid-spsc/             bounded single-producer / single-consumer lane
  solid-mpsc/             bounded multi-producer / single-consumer mailbox
tests/                    cross-crate tests of the persistent formats
benches/                  micro-benchmarks (cargo bench -p solid-engine-benches)
fuzz/                     fuzz targets (cargo-fuzz)
qualification/            long campaigns: crashes, power cuts, stress, compatibility, performance
docs/                     documentation
```

## Durability modes

| Mode | Response sent | Persistence |
|---|---|---|
| `memory` | After the in-memory transition | None: state is lost on restart |
| `balanced` | Most operations: before `fsync`. **Claim, ClaimBatch and ClaimDispatch: only after the claim is durable (AD-4)** | WAL with group commit |
| `strict` | After the `fsync` of the batch (group commit) | WAL, every acknowledged operation is durable |

An operation is never acknowledged before the level promised by its mode. SIGTERM and SIGINT stop the server in order: when its exit code is 0, nothing that was acknowledged is lost, in `balanced` and in `strict`. A WAL tail that cannot be proven safe is refused, never silently truncated (decision Q-C10); only the record that the process was writing when it was killed is removed, and its bytes are kept. Details, the unknown-outcome rule and recovery: [docs/DURABILITY.md](docs/DURABILITY.md).

## Quick start

```sh
cargo build --release
./target/release/solid-engine-server --config solid-engine.toml
cargo test --workspace
```

Rust 1.95 or later is required.

`solid-engine.toml` is your own configuration file (no sample is shipped). Configuration, environment variables and defaults: [docs/CONFIGURATION.md](docs/CONFIGURATION.md). Wire format: [docs/PROTOCOL.md](docs/PROTOCOL.md).

## Performance highlights

All figures come from **distinct campaigns** on a development machine (macOS arm64 unless stated). They are not the simultaneous performance of one configuration.

- Batch publication, memory mode, publication only: up to about 1.42 M jobs/s with 8 producers.
- Hyperlane, memory mode, 1 worker, 2 M jobs, window 1000, 256-byte payloads: 455 573 jobs/s, against 457 308 for a simplified Redis scenario.
- Memory mode against Redis Lua (which reproduces leases and fencing), 4 shards, window 8, median of 5 runs: 63 670 against 43 466 jobs/s with 1 worker, 69 962 against 56 795 with 8 workers, parity within noise at 32 workers.
- `balanced` claims are durable before the response (AD-4): about 6.6 k jobs/s with 1 Hyperlane worker. Older, much higher balanced figures are obsolete.
- Memory footprint at 1 M retained jobs: roughly 100 bytes per retained job; see [docs/MEMORY.md](docs/MEMORY.md) for the history and the split-done trade-off (lower rehash pauses for a small RSS increase).

Hardware, commands, limits and history: [docs/BENCHMARKS.md](docs/BENCHMARKS.md) and [docs/BENCHMARK_HISTORY.md](docs/BENCHMARK_HISTORY.md).

## Project status

SolidEngine is under active development. Every push is tested on Linux (x86_64) and macOS (arm64); crash, simulated power cut, stress, fuzzing and sanitizer campaigns run on the release candidates. Production hardware, a physical power cut and performance on an isolated machine remain outstanding. What is checked and what is not established: [docs/VALIDATION.md](docs/VALIDATION.md).

## Documentation

| Document | Content |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Shards, network, concurrency, crates |
| [docs/DURABILITY.md](docs/DURABILITY.md) | Memory, balanced and strict contracts; recovery |
| [docs/CONFIGURATION.md](docs/CONFIGURATION.md) | Options and environment variables |
| [docs/PARTITIONS.md](docs/PARTITIONS.md) | Division of a data directory into partitions |
| [docs/PROTOCOL.md](docs/PROTOCOL.md) | Binary protocol |
| [docs/MEMORY.md](docs/MEMORY.md) | Tables, retention, RSS |
| [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | Current performance |
| [docs/BENCHMARK_HISTORY.md](docs/BENCHMARK_HISTORY.md) | Earlier campaigns |
| [docs/VALIDATION.md](docs/VALIDATION.md) | CI, qualification, planned corrections, reservations |
| [docs/VALIDATION_HISTORY.md](docs/VALIDATION_HISTORY.md) | Earlier qualification campaigns |
| [docs/MIGRATION.md](docs/MIGRATION.md) | SolidJobs integration |
| [docs/INCARNATION.md](docs/INCARNATION.md) | Incarnation identifiers |
| [SECURITY.md](SECURITY.md) | AUTH, TLS, isolation |

## Code quality

No `#[allow]`, no dead code kept for later, no global warning suppression: the cause of a warning is fixed, not hidden. CI enforces `-D warnings` on `cargo check` (every feature alone included) and denies `clippy::allow_attributes`. The code is formatted with `cargo fmt --all` (default configuration), checked by CI. See [.github/copilot-instructions.md](.github/copilot-instructions.md).

## License

LGPL-3.0-or-later. See [LICENSE.txt](LICENSE.txt).
