# SolidEngine benchmarks (current results)

This page lists only the **current** results: those of the full relaunch of 8 December (macOS arm64). Older campaigns, superseded figures, ablations and prototypes are in [BENCHMARK_HISTORY.md](BENCHMARK_HISTORY.md). Memory/RSS results are in [MEMORY.md](MEMORY.md); authentication/TLS overhead is in [SECURITY.md](../SECURITY.md); environment variables are in [CONFIGURATION.md](CONFIGURATION.md).

## Read this first

- **The results below come from different campaigns. Never present them as the simultaneous performance of one configuration.** Each table answers one question with its own protocol (window, number of jobs, number of shards, repetitions).
- **The Redis workloads are subsets.** Unless stated otherwise Redis runs **without persistence**. `redis` is the simplified scheme (`LPUSH` / `RPOPLPUSH` / `LREM`: no lease, no fencing, no dedup, no delays, no `max_attempts`). `redis-lua` reproduces **lease + fencing only** (three atomic Lua scripts: push deduplicated by id, claim with lease + fencing token + reservation number, conditional ack); no delays, retries or lease expiry. Durabilities are not equivalent, and there is no crash test on the Redis side.
- **Platform: a macOS laptop (arm64), not native Linux, not production hardware.** Native Linux is not qualified. Run-to-run variability is ±10 % or more; gaps under 15 % are not reliable.
- Workload: `noop` (each worker loops `push → claim → ack` on one queue), 256 B payload.

## Methodology

| Item | Value |
|---|---|
| Machine | macOS 27.0.1 arm64, 12 CPU, TCP loopback, server in a separate process |
| Toolchain | rustc 1.97.1, Redis 8.10.0 |
| Server | `main` (HEAD `71c217b`) with the WAL writer `due = None` fix in the working tree (not committed at the time), binary sha256 `0a72bd1753dbca9fbebae57bc195291f277794c98c9b78a75fc65e8956f116ce` |
| Bench | corrected copy of the bench crate `../benchmark_solid_engine` (independent crate), sha256 `768f232a0ed77c3874aada41b5c61b4abcd0980f7d28ea72a192d6ad2836d845` |
| Campaign | 8 December, 14:37 → 16:08, 27 bench runs, under `caffeinate -i`; no ACK error, no panic, no system sleep (`pmset -g log`) |
| Statistic | median of 3 repetitions, except where stated (5 for the memory-vs-Lua table, 3 alternating rounds for the balanced check) |
| Latency | full cycle (push + claim + ack = 3 requests) |

Bench correction (for the record): two historical anomalies (panic `Malformed("unknown response type")` and `StaleReservation` 15/15 on `AckBatch`) came from the bench, not the engine. The bench now counts refused ACKs (`StaleReservation` separately from other codes), does not replay them, keeps the exact codes and marks the measurement invalid (`BILAN-ACK`). Reproduced with a 35 s `SIGSTOP` of the server; the engine correctly rejects expired reservations. The likely historical cause (the Mac sleeping) is not confirmed.

## (a) SolidEngine Memory vs Redis Lua (4 shards, window 8)

macOS arm64, `BENCH_SHARDS=4 BENCH_PARTITION=1`, 60 000 jobs, 256 B, **median of 5**, jobs/s. Current defaults: claim affinity, writer `yield`, adaptive shard spin of 100 µs (see CONFIGURATION.md).

| workers | redis | redis-lua | engine-memory | engine-balanced |
|---:|---:|---:|---:|---:|
| 1 | 102 071 | 43 466 | 63 670 | 1 390 |
| 8 | 220 161 | 56 795 | 69 962 | 4 332 |
| 32 | 240 466 | 58 666 | 55 275 | 19 320 |

Reading (ratios computed from the table):

- Memory vs redis-lua: ≈ ×1.46 at 1 worker, ≈ ×1.23 at 8, ≈ ×0.94 at 32 (within noise, Redis Lua slightly ahead).
- The simplified `redis` stays far ahead (it does no lease/fencing work).
- CPU cost per job remains clearly higher than Redis: it was measured on an earlier run at 8 workers at usr ≈ 49 µs (memory) vs ≈ 14 µs (redis-lua), sys 38–42 µs vs ≈ 3 µs (see history). This CPU cost is the main point to reduce.
- `engine-balanced` is low here because of the durable-proof-per-Claim rule (section d).

## (b) Hyperlane vs Redis (2 M jobs, window 1000)

4 shards, 2 M jobs, production window 1000, 256 B, **median of 3**, jobs/s. Redis without persistence; SolidEngine `memory` unless stated.

| mode | 1 worker | 8 workers |
|---|---:|---:|
| redis | 457 308 | 504 348 |
| Hyperlane memory, 256 credits | 455 573 | 434 304 |
| Hyperlane memory, 64 credits | 426 365 | 402 667 |
| Hyperlane balanced, 256 credits | 6 617 | 11 543 |
| `ClaimBatch` / `AckBatch` 100, memory | 79 091 | 88 769 |

Balanced check, 1 worker, Hyperlane 256 credits, window 1000, 3 alternating rounds (jobs/s): redis 453 091 (median; 448 415 – 454 137); SolidEngine balanced 1 producer 6 300 (6 011 – 6 484); 2 producers 6 255 (6 118 – 6 331), i.e. ≈ 0.014× Redis.

Reading: Hyperlane `memory` approaches Redis (0.93–1.00× at 1 worker, 0.80–0.86× at 8) — against the simplified Redis scheme (no persistence, no lease/fencing). Hyperlane is the push/credits subscription (`Subscribe`, `Dispatch`, `Credit`, `AckBatch`); `ClaimBatch`/`AckBatch` is the pull pipeline.

## (c) Pipelining (8 connections, `--window N` independent jobs in flight per connection)

Each slot advances alone (push → claim → ack → new push), `request_id` = slot. 8 workers, windows 1 / 8 / 32, 30 000 jobs, 256 B, median of 3, jobs/s.

| target | window 1 | window 8 | window 32 |
|---|---:|---:|---:|
| redis | 43 542 | 216 391 | 349 501 |
| redis-everysec | 37 514 | 158 145 | 235 859 |
| redis-always | 486 | 4 883 | 14 672 |
| redis-lua | 28 296 | 55 905 | 69 584 |
| redis-lua-everysec | 22 633 | 40 819 | 50 239 |
| redis-lua-always | 458 | 3 468 | 10 998 |
| engine-memory | 30 137 | 65 284 | 71 370 |
| engine-balanced | 1 007 | 4 479 | 22 442 |
| engine-strict | 366 | 1 784 | 7 027 |

Reading:

- engine-memory is ahead of redis-lua from window 8 (65 284 vs 55 905) and at window 32 (71 370 vs 69 584, within noise); the simplified redis (pipelined) is far ahead.
- Against durable Redis `always`, `engine-strict` reaches 0.75× (window 1), 0.37× (window 8) and 0.48× (window 32).
- Balanced and strict are bounded by one fsync per durable proof; throughput rises with concurrency or batching (`ClaimBatch`, production window), which amortises the sync. Latency is the latency of a whole job inside a queue of `window × connections` requests: it grows with the window.

## (d) Balanced durability: how to read the balanced numbers

Since commit `ddd32b7` (guarantee **AD-4**), a reservation (`Claim`) is acknowledged only after its **durable proof** (`fsync`), in `balanced` as in `strict`. This is the guarantee, not a defect; the cost is not removed.

- On macOS a `F_FULLFSYNC` lasts ≈ 3.5–4.2 ms (p50). Bisect, 1 worker: 13 514 → 234 jobs/s (×57.75), time per job 74 µs → 4.27 ms.
- With window 1 only one Claim per sync is possible. This is why Hyperlane balanced is ≈ 6.6 k jobs/s at 1 worker (6 617) and ≈ 11.5 k at 8 workers, ≈ 0.014× Redis.
- Throughput grows with concurrency or batching, which amortise the sync (see (c): 1 007 → 22 442 jobs/s from window 1 to 32).
- The `due = None` WAL-writer fix cancels the now pointless periodic-sync deadline after a successful Commit sync. Qualification measurement (1 worker, window 1): 243 → 358 jobs/s (+46–47 %). Another, experimental observation on instrumented binaries, Hyperlane balanced window 1000: 4 947 → 6 529 jobs/s (+32 %). No full A/B comparison on ordinary binaries; gain not shown at windows 32 and 100. It is merged into `main` (reserves: official v9 FAIL=1 because of a history pin; AD-5/TCP and W8/T4 tests are Linux-only; ClaimBatch/ClaimDispatch without a dedicated witness on macOS).
- Under virtualised Linux, 8 workers, window 100, Balanced reached 120 872 jobs/s (another campaign, not comparable). Native Linux not qualified.
- **Do not compare current balanced numbers with figures published before AD-4** (see history, marked OBSOLETE).

## (e) Honest reading, limitations, not measured

- Without persistence, SolidEngine is not systematically faster than Redis: it is behind the simplified Redis, close to / above Redis Lua depending on workers and window, and its CPU cost per job is well above Redis.
- `engine-balanced` and `engine-strict` are limited by fsync (≈ 3–5 ms on macOS via `F_FULLFSYNC`); `strict` goes beyond that only through pipelining/group commit.
- Memory (RSS) is higher than Redis (see MEMORY.md).
- **Not measured**: Redis Lua with delays, retries and lease expiry; durable Redis comparison beyond `everysec`/`always` subsets; native Linux; a single workload (noop); no deferred jobs, retries, big payloads, multi-queue; context switches (not exposed by macOS `ps`); latency of empty claims; return to idle after a burst; spin CPU cost at rest in the current default. At 512 workers the bench suffers `Connection reset` of unidentified cause.
- Known engine limit: the multi-shard claim scan is not atomic: under heavy contention a claim can return "empty" while a job has just been pushed (the bench retries).
- Variability ±10 % between runs; P4 results (Hyperlane balanced check) have one run per round.
- Intermittent stall of ≈ 3.6 s observed on Linux/Docker after a long read pause (cause unknown); see history.
- Tests that back the claims: `crates/solid-engine-server/tests/pipelining.rs` (out-of-order responses over 256 in-flight requests, 24 abrupt disconnections with a 4-connection limit), `crates/solid-engine-server/tests/durable_ack.rs` (in `strict` no success while the relevant shard's fsync is held; a failing fsync confirms nothing; one shard's fsync never releases another's responses; in `balanced` the response precedes the fsync). The guarantee is structural (responses travel in the shard `Commit` and are released by its writer after the fsync). Concurrency checking: Loom model tests exist for the SPSC lane and the directory sync (`crates/solid-spsc/tests/loom_spsc.rs`, `crates/solid-wal/tests/loom_dirsync.rs`); no ThreadSanitizer run.

## (f) How to reproduce

Micro-benchmarks of the building blocks (`benches/`: WAL commit with and without `fsync`, SPSC lane and MPSC mailbox hand-off) run with `cargo bench -p solid-engine-benches`. They only print throughputs and have no reference figures: use them to compare two revisions on the same machine. The end-to-end figures above come from the bench crate below.

The bench crate is `../benchmark_solid_engine`; flags: `--engine-bin P --redis-bin P --targets a,b --workers 1,4 --jobs N --payload BYTES --repeats N --window N`. Targets: `redis`, `redis-everysec`, `redis-always`, `redis-lua`, `redis-lua-everysec`, `redis-lua-always`, `engine-memory`, `engine-balanced`, `engine-strict`. Environment switches used here: `BENCH_SHARDS`, `BENCH_PARTITION`, `BENCH_HYPERLANE=N` (one subscription with N credits), `BENCH_BATCH=N` (`ClaimBatch`/`AckBatch` cycle), `BENCH_PRODUCERS=N`.

```
cargo build --release                      # in solid-engine/
cd ../benchmark_solid_engine && cargo build --release

# phase-5 style noop, window 1
./target/release/benchmark_solid_engine --jobs 30000 --repeats 3 --workers 1,8,32 \
    --targets redis,engine-memory,engine-balanced
./target/release/benchmark_solid_engine --jobs 6000 --repeats 3 --workers 1,8,32,128 --targets engine-strict

# (a) memory vs Redis Lua: 4 shards, window 8, 60 000 jobs, median of 5
BENCH_SHARDS=4 BENCH_PARTITION=1 ./target/release/benchmark_solid_engine \
    --jobs 60000 --repeats 5 --workers 1,8,32 --window 8 \
    --targets redis,redis-lua,engine-memory,engine-balanced

# (c) pipelining: repeat for --window 1, 8, 32
./target/release/benchmark_solid_engine --jobs 30000 --repeats 3 --workers 8 --window 8 \
    --targets redis,redis-everysec,redis-always,redis-lua,redis-lua-everysec,redis-lua-always,engine-memory,engine-balanced,engine-strict

# (b) Hyperlane, 2 M jobs, window 1000, 256 credits (use 64 for the other row)
BENCH_SHARDS=4 BENCH_HYPERLANE=256 ./target/release/benchmark_solid_engine \
    --jobs 2000000 --repeats 3 --workers 1,8 --window 1000 --targets engine-memory
# pull pipeline: BENCH_BATCH=100 instead of BENCH_HYPERLANE
```

The exact invocations of the 8 December campaign were not recorded verbatim in the source README; the commands above are reconstructed from the documented parameters and the bench's flags (check the bench's source for details). Compare runs only between the same bench binary. On a Mac run under `caffeinate -i` so that sleep does not invalidate ACKs.
