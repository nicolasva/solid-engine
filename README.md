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
  solid-engine-outbox/    experimental: jobs written in PostgreSQL by the transactions of an application
  solid-wal/              write-ahead log (segments, records, group commit, directory sync)
  solid-snapshot/         snapshot files (format, atomic publication, retention)
  solid-spsc/             bounded single-producer / single-consumer lane
  solid-mpsc/             bounded multi-producer / single-consumer mailbox
tests/                    cross-crate tests of the persistent formats
benches/                  micro-benchmarks (cargo bench -p solid-engine-benches)
fuzz/                     fuzz targets (cargo-fuzz)
qualification/            long campaigns: crashes, power cuts, stress, compatibility, performance
examples/                 a shop with a transactional outbox
docs/                     documentation
```

## Durability modes

| Mode | Response sent | Persistence |
|---|---|---|
| `memory` | After the in-memory transition | None: state is lost on restart |
| `balanced` | Most operations: before `fsync`. **Claim, ClaimBatch and ClaimDispatch: only after the claim is durable (AD-4)** | WAL with group commit |
| `strict` | After the `fsync` of the batch (group commit) | WAL, every acknowledged operation is durable |

An operation is never acknowledged before the level promised by its mode. SIGTERM and SIGINT stop the server in order: when its exit code is 0, nothing that was acknowledged is lost, in `balanced` and in `strict`. A WAL tail that cannot be proven safe is refused, never silently truncated (decision Q-C10); only the record that the process was writing when it was killed is removed, and its bytes are kept. Details, the unknown-outcome rule and recovery: [docs/DURABILITY.md](docs/DURABILITY.md).

## Transactional Integrity & End-to-End Durability

**Experimental, off by default, for PostgreSQL** and, after the version 1.5.0, [for a SQLite file](crates/solid-engine-outbox/SQLITE.md) and [for MariaDB](crates/solid-engine-outbox/MARIADB.md). An application that saves an order and then pushes its job can stop between the two: the order exists, its job does not. With the [transactional outbox](crates/solid-engine-outbox/README.md), the application writes the job as a row of its own database, in the same transaction, and the server reads it there.

- The business data and the job are committed together, or not at all.
- Each committed row is admitted once by the engine, whatever stops and whenever it stops, as long as the database and the engine keep what they have written. The engine has to be in `strict`.
- After a restore from a backup, the source closes and an operator decides: no job that may have been executed runs again by itself. [Some restores cannot be detected](crates/solid-engine-outbox/README.md#what-nothing-can-see) if nobody declares them.
- **This is not exactly-once.** A job runs at least once, and its effects have to be idempotent.

| A job that belongs to a transaction | Sidekiq, `transactional_push!` | Sidekiq with `sidekiq-staged_push` | SolidEngine, option `outbox-postgres` |
|---|---|---|---|
| Rollback of the transaction | no job | no job | no job |
| Where the job waits after the commit | memory of the process | table of the same database | table of the same database |
| The process stops between the commit and the push | the job is lost | the job is still in the table | the job is still in the table |
| Sent to the queue by | a callback after the commit | a separate process | the server |

`transactional_push!` is a part of Sidekiq; [sidekiq-staged_push](https://github.com/adamniedzielski/sidekiq-staged_push) is made by a third party. Read in their sources and documentation on 31 December 2026, Sidekiq 8.1.9.

[Databases and prerequisites](crates/solid-engine-outbox/README.md#what-the-database-must-keep) · [backups and restores](crates/solid-engine-outbox/README.md#backups-and-restores) · [what was tested, and what was not](docs/VALIDATION.md#transactional-outbox-experimental)

### Enable it

The default server cannot read any source. Six steps, each explained in [Installation](crates/solid-engine-outbox/README.md#installation):

1. Install the server with its option; it needs a C compiler: `cargo install solid-engine-server --features outbox-postgres`.
2. Create the three tables in the database of the application, with [`sql/postgresql.sql`](crates/solid-engine-outbox/sql/postgresql.sql).
3. Give the server its own PostgreSQL account, with the rights that the end of this script gives and no others.
4. In `solid-engine.toml`, set `durability = "strict"` and describe the source. The address of the database is in an environment variable:

   ```toml
   [[outbox.sources]]
   name = "orders"
   kind = "postgresql"
   url_env = "SOLID_OUTBOX_ORDERS_URL"
   schema = "app"
   channels = { mails = 5, bills = 6 }
   ```

5. Attach the source while the server is stopped. A new data directory first needs one start and one stop without this section. The second command repeats the identity that the first one prints:

   ```sh
   solid-engine-server --config solid-engine.toml --outbox orders --attach
   solid-engine-server --config solid-engine.toml --outbox orders --attach --confirm <identity>
   ```

6. Start the server: it prints `source orders: open`.

Then the application [writes its jobs](crates/solid-engine-outbox/README.md#what-the-application-writes) in its transactions. Once attached, the data directory only starts with its source in the configuration, and solid-engine 1.4.2 or older refuses it; the way back is a [release](crates/solid-engine-outbox/README.md#release).

### An example: a shop

[`examples/outbox-orders`](examples/outbox-orders) is a small web application with PostgreSQL, SolidEngine and an ordinary SolidJobs worker. The order, its stock and the job that sends its receipt are in one transaction. It needs Docker with Compose, and `curl`:

```sh
cd examples/outbox-orders
./try.sh                      # orders while the engine, the worker and the database are killed, then the accounts
docker compose down --volumes # removes everything
```

One of its runs ended with 849 orders and 849 receipts. Some orders had no answer, because the database had stopped, and each committed one still has its receipt. It shows how to write the transaction and the job; it is not a model for production.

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
| [crates/solid-engine-outbox](crates/solid-engine-outbox/README.md) | Transactional outbox (experimental): installation, old rows, restores, limits |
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
