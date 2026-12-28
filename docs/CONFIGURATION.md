# Configuration

Environment variables are read once at process startup. Durability campaigns were run with 2 to 4 shards.

## Command line

| Command | Effect |
|---|---|
| `solid-engine-server [--config <file>]` | Starts the server |
| `solid-engine-server --config <file> --activate-partitions` | Server stopped: says whether the data directory can be divided into partitions, and changes nothing |
| … `--activate-partitions --copy <directory>` | The same, and says whether `<directory>` is a complete copy of the data directory. Changes nothing |
| … `--activate-partitions --copy <directory> --confirm-irreversible <storage.data_dir>` | Divides the data directory. **There is no way back** except the copy ([PARTITIONS.md](PARTITIONS.md)) |

## Defaults (verified in code)

| Setting | Default | Note |
|---|---|---|
| `storage.durability` | **`memory`** | `balanced` and `strict` require `storage.data_dir` |
| `storage.sync_interval_ms` | 10 | must be > 0; `fsync` frequency in `balanced`; **not a bound of the losses** ([DURABILITY.md](DURABILITY.md#what-balanced-can-lose)) |
| `storage.snapshot_every_records` | 100,000 | 0 = never; `SOLID_ENGINE_SNAPSHOT_EVERY` takes precedence |
| `storage.snapshot_single_flight` | `false` | a single snapshot in flight per shard: less memory and shorter pauses on a slow disk, see [WAL backpressure](#wal-backpressure-balanced); `SOLID_ENGINE_SNAPSHOT_SINGLE_FLIGHT=1` or `0` takes precedence |
| `SOLID_ENGINE_SNAPSHOT_MAX_CONCURRENT` | 0 (unlimited) | experimental: global limit on simultaneous snapshots |
| `SOLID_MAX_PENDING_WAL_BYTES` | 64 MiB per shard | see "WAL backpressure" |
| `SOLID_PIN_THREADS` | disabled | `1` to enable |
| `SOLID_ENGINE_SNAPSHOT_WORKER` | disabled | `1` to enable (experimental) |
| `engine.shards` / `engine.mailbox_capacity` | 4 / 4096 | |
| `limits.max_payload_bytes` | 1 MiB | |
| `limits.max_jobs_per_shard` | 1,000,000 | |
| `jobs.completed_retention_ms` | 60,000 | also the `PushBatch` deduplication window for completed jobs, and the one of cancelled jobs |
| `jobs.dead_retention_ms` | 604,800,000 | the same for dead jobs (7 days) |

A new retention can be given at each start, longer or shorter. It applies to the jobs that finish afterwards and to the finished ones that this start reads in the journal; those of the last snapshot keep the end of their retention.

**Shard sizing:** `memory`, `balanced` and `strict` modes were tested with 16, 17 and 32 shards. WAL counters are now sized to support shard identifiers up to the configuration limit of 65,535 shards. Functional, recovery and performance tests were not extended to that limit. The performance measurements shown are not a capacity guarantee at that scale.

## WAL backpressure (`balanced`)

The shard sends batches to the writer. To bound the memory of batches sent but not yet written, each shard waits, before sending a new batch, for its writer's backlog to drop **below** the cap:

- `SOLID_MAX_PENDING_WAL_BYTES`: cap in WAL bytes (complete frames) per shard. **Default: 67,108,864 (64 MiB).** `0` = unlimited. The old name `SOLID_ENGINE_WAL_MAX_PENDING_BYTES` is still accepted; a non-numeric value is ignored and the default applies. The value is read once per process.
- `SOLID_ENGINE_WAL_MAX_PENDING_RECORDS` (experimental): same mechanism in number of records; **0 (unlimited) by default**. Both caps apply together: as soon as one is crossed, the shard waits.
- Bytes are counted when sent and released **after the write** by the writer (not after the `fsync`): the cap bounds process memory, not the durability window. A write error releases nothing; the wait is then interrupted so that the writer's error is published.
- **This is not a strict, instantaneous memory limit.** The cap is soft: a batch is sent as soon as the backlog already queued is not above the cap, so the backlog may exceed it by **at most one batch** (maximum observed: ≈ 1.12 to 1.18 MB for a 1 MiB cap with 32 and 64 KB payloads). Other memory consumers (snapshots, jobs, allocator, network buffers) are not covered.
- **Snapshots wait in the same queue and are not counted.** Every `snapshot_every_records` records, the shard sends a complete copy of its state to the writer, even when the previous copies are not written yet. If records arrive faster than the disk takes the snapshots, several copies wait in memory. Measured on a disk limited to 45 MB/s (one shard, `balanced`, 32-byte payloads, 4 s of pushes): 1.1 million jobs, 1.2 GB of memory, push p99 of 550 to 690 ms. With `snapshot_single_flight = true`, the same clients pushed 1.5 million jobs with 0.73 GB and a p99 of 8 to 9 ms. The next snapshot then waits for the end of the previous one, so a start after a crash can have a longer journal to read. Worth enabling when the disk is slow or the state is large.
- The wait blocks the shard thread; back-pressure reaches clients through queues and TCP buffers. `strict` mode does not use this cap.
- Observability: `solid_engine_server::engine::pending_wal_bytes(shard)`, and the `pwb=` field of the `wal_lag` line if `SOLID_ENGINE_WAL_LAG` is set.

## Output backpressure per connection

Each connection has a bounded response queue. The reader thread stops reading new commands when either limit is reached; shards never block. There are **two** limits:

- `SOLID_ENGINE_OUT_LIMIT`: number of queued responses (default 8192; values ≤ 0 or unparseable fall back to the default).
- `SOLID_ENGINE_OUT_BYTES`: byte budget of estimated encoded responses queued or committed per connection (default 32 MiB, `OUT_BYTES_DEFAULT` in `crates/solid-engine-server/src/net.rs`; same fallback rule). It must be ≥ `limits.claim_response_max_bytes` + 64 KiB slack (`OUT_SLACK`, for headers, control frames and responses not reserved individually); `validate_out_budget` checks this at startup and refuses a configuration where a maximal response could never be admitted.

The older statement that the budget counts responses and not bytes is obsolete: large responses (`Dispatch` of big jobs) are now bounded by the byte budget.

Historical measurement (before the byte budget; Linux, Docker, 12 CPU): a client sending 300,000 requests without reading raised RSS by ≈ 24 MB (versus ≈ 120 MB without a limit) and the queue peak stayed ≈ limit + 256 (`slow_client`). Throughput unchanged (6 pairs, 1 producer: 505 k with limit, 507 k without). A client that only writes without ever reading blocks itself (TCP window): it must read in parallel (responses and `Dispatch`). Control messages (`Credit`, `AckBatch`) remain behind the reader suspension: they progress as soon as the client reads (`hyperlane_saturation`). There is no maximum blocking time or automatic disconnection yet.

## Thread pinning (optional)

`SOLID_PIN_THREADS=1` pins the thread of shard `i` to core `i % n` of the list returned by `core_affinity::get_core_ids()`. **Disabled by default.** The `shard -> core` assignment is written to stderr at startup; a refusal by the system (cgroups, container, macOS) produces a non-blocking warning. It does not apply to WAL threads or to `SOLID_ENGINE_REACTOR_DIRECT` mode. No latency gain has been measured for this option.

## Asynchronous snapshot worker (experimental, disabled by default)

`SOLID_ENGINE_SNAPSHOT_WORKER=1` moves snapshot publication (write, `sync_all`, `rename`) from the writer to one thread per shard; the writer keeps the WAL boundary, rotation and cleanup. It is validated in recovery and reduces writer backlog, but under continuous snapshots (`snapshot_every_records` = 20 in the bench, an artificial stress) it was measured with 2 to 5 % lower throughput and a p50 about 5 % higher (≈ 5 µs); the cause is not identified. Without frequent snapshots, no detectable difference. **Do not enable in production.**

## Spin, writer and affinity tuning

One table of defaults (verified in `crates/solid-engine-server/src/engine.rs` and `net.rs`). Earlier "spin default 0" statements in historical measurements predate these defaults.

| Variable | Default | Effect |
|---|---|---|
| `SOLID_ENGINE_SPIN_SHARD_US` | 100 µs | Busy-wait of a shard before sleeping. Adaptive: spins are skipped after misses |
| `SOLID_ENGINE_SPIN_WRITER_US` | 0 | Busy-wait of a connection response writer |
| `SOLID_ENGINE_WRITER_LINGER_US` | 0 | Experimental: maximum wait for one more frame before writing to the network |
| `SOLID_ENGINE_SPIN_BACKOFF` | 2 | Exponent cap of the adaptive back-off (0 = fixed spin, 2 = up to 3 skipped waits, 6 = 63); values above 6 are capped to 6 |
| `SOLID_ENGINE_CLAIM_AFFINITY` | on | Experimental: a connection starts its claims at the shard of its last push; `0` disables |
| `SOLID_ENGINE_WRITER_YIELD` | on | Writer yields once before sleeping; `0` disables |
| `SOLID_ENGINE_WRITER_ENCODE` | on | Responses are encoded on the writer thread; `0` restores encoding in the shard callback |

The three `_US` variables are capped at 100 µs (`MAX_SPIN_US`; a larger value is lowered to 100 with a warning). An unparseable value falls back to the default with a warning (also for `SOLID_ENGINE_SPIN_BACKOFF`).

## Reactor and fusion (experimental, Linux)

- `SOLID_ENGINE_REACTORS=N`: number of reactors (default 0 = threaded path, the default). Subscriptions (`Subscribe`) then need the fusion mode; without it they are refused.
- `SOLID_ENGINE_REACTOR_DIRECT`: fusion mode (the reactor owns its shard); honoured only on Linux (and in tests); enabled when the variable is set.
- `SOLID_ENGINE_REACTOR_PIN`: pins reactors to cores (enabled when set; not measured).
- `SOLID_ENGINE_REACTOR_DRAIN_US`: reactor drain parameter (default 0).
- `SOLID_ENGINE_SPSC=1`, `SOLID_ENGINE_SPSC_SLOTS`: SPSC queues; Linux only (ignored elsewhere), requires `SOLID_ENGINE_REACTORS>0`, incompatible with `SOLID_ENGINE_REACTOR_DIRECT`; an invalid slot count is a startup error.
- The fusion mode and the SPSC queues are refused at startup when the data directory is divided into partitions.

## Environment variable reference

Stability: **stable** = documented behaviour; **experimental** = disabled or tuning-only, no demonstrated gain; **diagnostic** = observation or test only, not for production.

| Variable | Default | Effect | Status |
|---|---|---|---|
| `SOLID_ENGINE_AUTH_TOKEN` | unset | TCP `AUTH` token; takes precedence over `server.auth_token_file` and `server.auth_token` (see [SECURITY.md](../SECURITY.md)) | stable |
| `SOLID_ENGINE_OUT_LIMIT` | 8192 | Queued responses per connection | stable |
| `SOLID_ENGINE_OUT_BYTES` | 32 MiB | Byte budget per connection (≥ `claim_response_max_bytes` + 64 KiB) | stable |
| `SOLID_MAX_PENDING_WAL_BYTES` | 64 MiB | WAL backlog cap per shard (`balanced`); `0` = unlimited | stable |
| `SOLID_ENGINE_WAL_MAX_PENDING_BYTES` | — | Legacy name of the above | stable (legacy) |
| `SOLID_ENGINE_WAL_MAX_PENDING_RECORDS` | 0 | WAL backlog cap in records | experimental |
| `SOLID_PIN_THREADS` | off | `1` pins shard threads to cores | experimental |
| `SOLID_ENGINE_SNAPSHOT_EVERY` | `storage.snapshot_every_records` | Overrides snapshot frequency | stable |
| `SOLID_ENGINE_SNAPSHOT_SINGLE_FLIGHT` | `storage.snapshot_single_flight` | `1` enables, other value disables | stable |
| `SOLID_ENGINE_SNAPSHOT_WORKER` | off | Async snapshot worker | experimental |
| `SOLID_ENGINE_SNAPSHOT_MAX_CONCURRENT` | 0 (unlimited) | Global limit of simultaneous snapshots | experimental |
| `SOLID_ENGINE_SNAPSHOT_RETAIN_GENERATIONS` | 1 | Snapshot generations kept (`1` or `2`; other value is an error) | experimental |
| `SOLID_ENGINE_WAL_ROTATE_BYTES` | 0 (off) | WAL segment rotation threshold in bytes | experimental |
| `SOLID_ENGINE_WAL_SEGMENT_HARD_BYTES` | 2 × rotate threshold (never below it) | Hard segment cap, used with the above | experimental |
| `SOLID_ENGINE_WAL_CAPACITY_BYTES` | unset | WAL capacity limit passed to `Engine::start`; no effect in `memory` mode; refused when the data directory is divided into partitions | experimental |
| `SOLID_ENGINE_WAL_CAPACITY_RELEASE` | off | `1` enables capacity release (needs `SOLID_ENGINE_WAL_CAPACITY_BYTES`) | experimental |
| `SOLID_ENGINE_WAL_CAPACITY_EXPLICIT_SYNC` | off | `1` enables explicit sync requests in the capacity registry | experimental |
| `SOLID_ENGINE_WAL_CAPACITY_PRESSURE_SNAPSHOT` | off | `1` enables snapshot under capacity pressure | experimental |
| `SOLID_ENGINE_WAL_CAPACITY_PRESSURE_MULTISHARD` | off | `1` allows that pressure snapshot with more than one shard | experimental |
| `SOLID_ENGINE_INCARNATION_MIGRATE` | unset | `1` lets an interrupted first start finish publishing `ENGINE_GEN` when at least one valid `INCARNATION` exists. It does **not** allow a non-empty state without `INCARNATION`, which stays refused (see [INCARNATION.md](INCARNATION.md)) | stable |
| `SOLID_ENGINE_SPIN_SHARD_US`, `SOLID_ENGINE_SPIN_WRITER_US`, `SOLID_ENGINE_WRITER_LINGER_US`, `SOLID_ENGINE_SPIN_BACKOFF`, `SOLID_ENGINE_CLAIM_AFFINITY`, `SOLID_ENGINE_WRITER_YIELD`, `SOLID_ENGINE_WRITER_ENCODE` | see table above | Spin / writer tuning | experimental |
| `SOLID_ENGINE_REACTORS`, `SOLID_ENGINE_REACTOR_DIRECT`, `SOLID_ENGINE_REACTOR_PIN`, `SOLID_ENGINE_REACTOR_DRAIN_US`, `SOLID_ENGINE_SPSC`, `SOLID_ENGINE_SPSC_SLOTS` | off / 0 | Reactor, fusion, SPSC | experimental |
| `SOLID_ENGINE_CLAIM_FANOUT`, `SOLID_ENGINE_HYPER_FANOUT` | off | Reserve on all shards in parallel; enabled when set (any value); no demonstrated gain | experimental |
| `SOLID_ENGINE_DISPATCH_TRACE` | unset | Dispatcher, WAL and shard phase timings | diagnostic |
| `SOLID_ENGINE_WAL_LAG` | unset | Prints writer backlog every 100 ms; detailed counters need feature `wal-diagnostics` | diagnostic |
| `SOLID_ENGINE_WAL_OBSERVER` | off | Enabled when set to anything other than `0` | diagnostic |
| `SOLID_ENGINE_WAL_STATS_FILE` | unset | WAL perf stats file prefix (feature `wal-perf-stats`) | diagnostic |
| `SOLID_ENGINE_SPIN_STATS` | unset | Prints `spin_stats` every 500 ms | diagnostic |
| `SOLID_ENGINE_COUNTERS_FILE` | unset | Periodically writes counters to a file | diagnostic |
| `SOLID_ENGINE_MEM_STATS`, `SOLID_ENGINE_MEM_STATS_MS` | off / 5000 | Periodic memory diagnostics and interval | diagnostic |
| `SOLID_ENGINE_REACTOR_STATS`, `SOLID_ENGINE_P4C_STATS_FILE` | unset | Reactor profile / output-queue stats file | diagnostic |
| `SOLID_ENGINE_SNAPSHOT_SKIP_IO` | unset | Encodes then discards snapshots to isolate I/O cost; set = on | diagnostic |
| `SOLID_ENGINE_ROTATE_EVENTS_US`, `SOLID_ENGINE_SYNC_EVENTS_US` | unset | Log rotation / sync events slower than the threshold (µs) on stderr | diagnostic |
| `SOLID_ENGINE_DIAG_PUBLISH`, `SOLID_ENGINE_DIAG_WAL_CAP_BYTES` | unset / 512 MiB | Snapshot publication step skipping and WAL cap for diagnostics | diagnostic |
| `SOLID_ENGINE_TEST_*` (`TEST_SNAPSHOT_CRASH_AT`, `TEST_SNAPSHOT_DELAY_MS`, `TEST_ROTATION_*`, `TEST_REMOVE_CRASH_NTH`, `TEST_WAL_SKIP`, `TEST_GEN_FAULT`, `TEST_INC_FAULT`) | unset | Fault injection and test hooks | test only |

## Test and diagnostic features (non-production)

Disabled by default and absent from the standard binary:

- Cargo feature `snapshot-fault-injection`: stop points and delays in snapshot publication (`SOLID_ENGINE_TEST_SNAPSHOT_CRASH_AT`, `SOLID_ENGINE_TEST_SNAPSHOT_DELAY_MS`);
- Cargo feature `wal-diagnostics`: detailed writer counters and log, enabled at runtime by `SOLID_ENGINE_WAL_LAG`; `SOLID_ENGINE_WAL_LAG` alone already prints a backlog state every 100 ms.

`SOLID_ENGINE_SNAPSHOT_SKIP_IO`, `SOLID_ENGINE_SPIN_*`, `SOLID_ENGINE_REACTOR_*`, `SOLID_ENGINE_WRITER_*` and `SOLID_ENGINE_*_STATS` are experimental or diagnostic.

**Diagnostics API change:** with the `wal-diagnostics` feature, the former public arrays `DIAG_ENCODE_NS` and `DIAG_WRITE_NS` are replaced by `diag_encode_ns(i)` and `diag_write_ns(i)`.
