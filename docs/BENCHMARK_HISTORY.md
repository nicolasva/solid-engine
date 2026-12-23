# SolidEngine benchmark history

Translated record of earlier campaigns, ablations and prototypes. **Current results are in [BENCHMARKS.md](BENCHMARKS.md).** Original numbers are kept for the record.

Global caveats: each section comes from a different campaign and must not be read as simultaneous performance of one configuration; Redis workloads are subsets (no persistence unless stated; Lua = lease + fencing only); macOS laptop or Linux under Docker Desktop, never production hardware.

> **OBSOLETE for Balanced: measured before AD-4 (commit `ddd32b7`: the Claim is durable before the response in balanced); do not compare with current numbers.** This applies to: phase-5 balanced figures 13 609 / 30 444 / 33 222 jobs/s, the 560 k jobs/s Hyperlane balanced of the Linux `camp10` campaign, the balanced-vs-Redis-Lua percentages +46 % / +41 % / +55 %, and the 31 k / 45 k / 58 k balanced pipelining table.

Notes on defaults mentioned in these sections: where "spin default 0 µs" appears it is **historical**. Current defaults: shard spin 100 µs (adaptive), writer spin 0, linger 0 (see [CONFIGURATION.md](CONFIGURATION.md)).

## Contents

1. Hyperlane vs Redis, Linux/Docker (2 M jobs)
2. Balanced with snapshots vs Redis, `camp10` (Linux/Docker)
3. Phase 5 benchmark (macOS, window 1)
4. What changed the most (WAL writer)
5. Pipelining table (pre-AD-4 balanced)
6. Redis with Lua scripts (early run)
7. Simplified Redis comparison
8. Performance diagnostics and spin ablation
9. Honest reading (phase 5)
10. Linux (Docker Desktop), CPU topology, Redis Lua, experimental reactor
11. Coordination with shards and spin (negative result)
12. Zero-Dispatch prototype
13. Network defaults: claim affinity and writer `yield`
14. Relaunch Redis / Redis Lua / SolidEngine (4 shards, window 8)
15. Full relaunch of 8 December (superseded details → BENCHMARKS.md)

---

## 1. Hyperlane vs Redis (Linux, Docker, 12 CPU, 4 shards, 2 M jobs, 256 B, mean of 3 runs)

*Historical – partially superseded by BENCHMARKS.md section (b) (macOS, 8 December). The balanced row is OBSOLETE for Balanced: measured before AD-4; do not compare with current numbers.*

Production window of 1000 jobs per round trip for all; Redis without persistence (LPUSH/RPOPLPUSH/LREM), SolidEngine `memory` unless stated. Run-to-run variability ±10 %.

| Config (jobs/s) | 1 worker | 8 workers |
|---|---:|---:|
| Redis | 520 k | 536 k |
| Hyperlane, 256 credits | 412 k | 518 k |
| Hyperlane, 64 credits | 317 k | 509 k |
| Hyperlane, 256 credits, balanced (**OBSOLETE for Balanced: measured before AD-4**) | 319 k | 421 k |
| Fusion, 64 credits | 238 k | 479 k |
| `ClaimBatch` / `AckBatch` pipeline | 136 k | 153 k |

Lessons: (1) 40 000-job benchmarks were dominated by startup; (2) with a production window of 64, `Dispatch` frames contained on average only 15 to 25 jobs and the bench capped at ≈ 300 k at 1 worker; (3) the server reader waited for the `AckBatch` before reading the next `Credit`: asynchronous handling raised 1 worker from 297 k to 411 k; (4) the engine alone (`examples/engine_batch.rs`, no network, 1 shard, batches of 100) does ≈ 590 k jobs/s: the ceiling comes from the network path, not from the shards. Redis stays ahead at 1 worker (≈ 79 %) and roughly level at 8 workers (≈ 97 %), but without durability, leases or fencing.

**Fusion** (experimental, Linux, off by default): `SOLID_ENGINE_REACTORS=4 SOLID_ENGINE_REACTOR_DIRECT=1`. The reactor owns its shard and serves subscriptions locally; other shards are reached by asynchronous reservation. No gain demonstrated against the thread path, which remains the default. `SOLID_ENGINE_REACTOR_PIN=1` pins reactors to cores (not measured). `SOLID_ENGINE_HYPER_FANOUT=1` reserves on all shards in parallel (no gain demonstrated).

## 2. Balanced with snapshots vs Redis (Linux, Docker, 12 CPU, campaign `camp10`)

*Historical – superseded by BENCHMARKS.md (b)/(d). **OBSOLETE for Balanced: measured before AD-4; do not compare with current numbers.** In particular the 560 k jobs/s Hyperlane balanced claim is obsolete: with AD-4, Hyperlane balanced at 1 worker on macOS is ≈ 6.6 k jobs/s (durable proof per Claim).*

4 shards, 2 M jobs, 256 B, 256 credits, 1 worker, total production window 1000 (`BENCH_PRODUCERS=N`, window 1000/N per producer), 3 alternating runs per configuration, no instrumentation. SolidEngine in **balanced, WAL and snapshots active**; Redis **without persistence** (LPUSH/RPOPLPUSH/LREM, full cycle on each connection). Individual values in jobs/s:

| Config | Run 1 | Run 2 | Run 3 | Mean |
|---|---:|---:|---:|---:|
| Redis, 1 connection | 526 468 | 536 233 | 497 067 | 520 k |
| Hyperlane balanced, 1 producer | 591 694 | 540 588 | 546 849 | 560 k |
| Redis, 2 connections | 534 262 | 528 447 | 543 097 | 535 k |
| Hyperlane balanced, 2 producers | 538 123 | 503 984 | 546 521 | 530 k |

Reading (at the time): with 1 producer, balanced was ahead of Redis in all 3 pairs (+7.7 % on average, ≈ +5 % without the 592 k run, within noise); with 2 producers, parity (−1.1 %, 2 runs of 3 ahead). Per-run noise up to ±10 %. **This is not an equivalence of guarantees** (Redis without durability, different protocols): these figures compare the throughput of one scenario, not two equivalent systems. `memory` was ≈ 515 k (1 producer) and ≈ 538 k (2) in campaign `camp9`; `strict` was not re-measured (fsync ceiling).

What changed the multi-producer balanced path (paired comparisons, same binary, 3 alternating runs):

- **Snapshots written by the WAL thread.** The shard encoded the state then waited for the snapshot write and `sync_all` (40 to 110 ms): stalls above 10 ms per production window. The shard now sends the encoded state into the WAL FIFO without waiting; the WAL attaches it to the exact sequence and publishes, rotates and deletes safely. Balanced 2 producers: 334 k → 477 k. Encoding remains on the shard (10–15 ms per snapshot). Recovery tested with simulated intermediate states (`crash_between_snapshot_steps_recovers_exactly`) and restarts; a real SIGKILL test (`sigkill_during_continuous_snapshots_loses_no_confirmed_push`, Strict, 25 kills at varied delays, 23 747 confirmed jobs all found) covers continuous snapshots, without targeting specific phases or simulating a power cut.
- **Response encoding on the writer thread** (default; `SOLID_ENGINE_WRITER_ENCODE=0` restores encoding in the shard callback). Frame encoding cost ≈ 1.3 µs per command on the shard thread. Balanced: 1 producer 498 k → 519 k (+4 %), 2 producers 445 k → 534 k (+20 %); 12 pairs of 12 favourable, then 450 k → 530 k in `camp10`.
- **Negative results:** Fusion, parallel reservation across shards (`SOLID_ENGINE_CLAIM_FANOUT`), snapshot-buffer pre-allocation (no gain).

Known limits (at the time):

- **Bounded response queue per connection**: the reader thread stops reading new commands when ≥ `SOLID_ENGINE_OUT_LIMIT` responses (8192 by default) are waiting to be written; shards never block. A client sending 300 000 requests without reading raises RSS by ≈ 24 MB (vs ≈ 120 MB without the limit) and the queue peak stays ≈ limit + 256 (`slow_client`). Throughput unchanged (6 pairs, 1 producer: 505 k with limit, 507 k without). The budget counts responses, not bytes: large responses (`Dispatch` of big jobs) bound memory less well. A client that only writes and never reads blocks itself (TCP window): it must read in parallel (responses and `Dispatch`). Control messages (`Credit`, `AckBatch`) stay behind the reader suspension: they progress as soon as the client reads (`hyperlane_saturation`). There is no maximum blocking delay or automatic disconnect yet.
- **Intermittent stall of about 3.6 s** at drain after a long read pause (1 run in 10 in each variant), cause unknown.
- Linux measurements under Docker only; macOS not retested after these changes.

Diagnostics: `SOLID_ENGINE_DISPATCH_TRACE=<file>` writes dispatcher timings, WAL (queue depth, fsync, snapshots) and shard phases (wait, `apply`, journaling, responses). Preloaded backlog (`BENCH_PRELOAD=1`, consumption only): 858 k to 956 k jobs/s — not an end-to-end throughput. Only compare runs of the same bench binary.

## 3. Phase 5 benchmark (macOS, window 1)

*Historical – the Memory/Strict columns are superseded by the 8 December relaunch in BENCHMARKS.md; the balanced pre-AD-4 figures below are OBSOLETE for Balanced.*

Bench: `../benchmark_solid_engine` (independent crate).

```
cargo build --release            # in solid-engine/
cd ../benchmark_solid_engine && cargo build --release
./target/release/benchmark_solid_engine --jobs 30000 --repeats 3 --workers 1,8,32 \
    --targets redis,engine-memory,engine-balanced
./target/release/benchmark_solid_engine --jobs 6000 --repeats 3 --workers 1,8,32,128 --targets engine-strict
```

**Conditions**: macOS 27.0.1 arm64, 12 CPU, rustc 1.97.1, Redis 8.10.0, TCP loopback, server in a separate process, window 1. Server: `main` (HEAD `71c217b`) with the WAL-writer `due = None` fix in the working tree (not committed), binary sha256 `0a72bd1753dbca9fbebae57bc195291f277794c98c9b78a75fc65e8956f116ce`. Bench: corrected copy (sha256 `768f232a0ed77c3874aada41b5c61b4abcd0980f7d28ea72a192d6ad2836d845`); campaign run under `caffeinate -i`, relaunch of 8 December 14:37–16:08, no ACK error. Noop workload: each worker loops `push → claim → ack` on one queue, 256 B payload, median of 3 repetitions (30 000 jobs per run, 6 000 for `strict`). Redis reproduces the SolidJobs scheme (`LPUSH`, `RPOPLPUSH`, `LREM`), **without persistence**: comparable to `engine-memory` only. The durable comparison (Redis AOF) was not done at that point. Latencies = full cycle (3 requests).

Jobs/s (ratio to Redis in parentheses):

| workers | redis | engine-memory | engine-balanced | engine-strict |
|---:|---:|---:|---:|---:|
| 1 | 17 070 | 12 199 (0.71×) | 429 (0.03×) | 121 (0.01×) |
| 8 | 43 772 | 30 317 (0.69×) | 1 073 (0.02×) | 361 (0.01×) |
| 32 | 55 713 | 33 506 (0.60×) | 2 718 (0.05×) | 1 129 (0.02×) |
| 128 | – | – | – | 2 788 |

**Balanced changed.** The old `balanced` figures of this bench (**OBSOLETE for Balanced: measured before AD-4; do not compare with current numbers** — 13 609 jobs/s at 1 worker, 30 444 at 8, 33 222 at 32) are no longer representative: since commit `ddd32b7` (guarantee AD-4), a reservation (`Claim`) is allowed only after its durable proof (`fsync`) in `balanced` as in `strict`. macOS bisect, 1 worker: 13 514 → 234 jobs/s (×57.75), time per job 74 µs → 4.27 ms; a `F_FULLFSYNC` lasts ≈ 3.5–4.2 ms (p50). This cost is the guarantee, not a defect; it is not removed. With window 1 only one Claim per sync is possible; throughput rises with concurrency or batches (`ClaimBatch`, production window), which amortise the sync.

Candidate fix `due = None`: after a Commit whose sync succeeded, the now pointless periodic-sync deadline is cancelled (1 worker, window 1: 243 → 358 jobs/s, +47 %, qualification measurement D1654). Gain not shown at windows 32 and 100. Merged into `main` (reserves: official v9 FAIL=1 by history pin, AD-5/TCP and W8/T4 tests reserved to Linux, ClaimBatch/ClaimDispatch without dedicated witness on macOS). Under virtualised Linux, 8 workers and window 100, Balanced reached 120 872 jobs/s (another campaign, not comparable). Native Linux not qualified.

Latencies (µs, full cycle; the balanced rows are post-AD-4):

| target | workers | p50 | p99 | p99.9 |
|---|---:|---:|---:|---:|
| redis | 1 | 57 | 82 | 130 |
| engine-memory | 1 | 78 | 119 | 152 |
| engine-balanced | 1 | 2 511 | 6 043 | 9 105 |
| engine-strict | 1 | 8 975 | 9 693 | 15 177 |
| redis | 32 | 537 | 889 | 993 |
| engine-memory | 32 | 956 | 1 131 | 1 297 |
| engine-balanced | 32 | 10 503 | 28 332 | 35 226 |
| engine-strict | 32 | 26 763 | 48 880 | 56 029 |

Group commit in `strict` (counters temporarily instrumented, sum over the 4 shards):

| workers | operations per fsync | mean fsync duration |
|---:|---:|---:|
| 32 | 5.5 | 5.0 ms |
| 128 | 21 | 5.2 ms |

Batch size follows the concurrency available per shard; the `strict` ceiling is the fsync cost (≈ 3 ms idle, ≈ 5 ms under load on macOS).

RSS: Redis ≈ 7.5–8 MB; SolidEngine ≈ 16–19 MB (memory), ≈ 39–44 MB (balanced), ≈ 31–44 MB (strict). (See MEMORY.md.)

## 4. What changed the most

*Historical.*

Before the dedicated WAL writer, `balanced` did 2 973 / 3 824 / 6 227 jobs/s (1 / 8 / 32 workers) (**OBSOLETE for Balanced: measured before AD-4**). The measurement showed that the shard was wasting its time in its own `write` calls (~30 µs each, spikes of several ms) on a file being fsync'ed, and not in the fsync itself. A simple separate fsync thread even made the figures worse; only a thread owning the whole WAL fixed the problem.

## 5. Pipelining (8 connections, `--window N` independent jobs in flight per connection)

*Historical – superseded by the 8 December pipelining table in BENCHMARKS.md (c). **OBSOLETE for Balanced: measured before AD-4; do not compare with current numbers** (balanced 31 k / 45 k / 58 k).*

Each slot advances alone (push → claim → ack → new push), `request_id` = slot. Median of 3 runs, 30 000 jobs, 256 B.

| window | balanced jobs/s (OBSOLETE for Balanced) | balanced p99 (OBSOLETE) | strict jobs/s | strict p99 |
|---:|---:|---:|---:|---:|
| 1 | 31 239 | 391 µs | 316 | 43 ms |
| 8 | 45 138 | 2.0 ms | 1 915 | 57 ms |
| 32 | 58 009 | 15.7 ms | 7 056 | 61 ms |

Strict without pipelining: 996 jobs/s (32 connections) and 3 567 jobs/s (128 connections).

Latency is that of a complete job (3 operations) inside a queue of `window × connections` requests: it grows with the window. This table predates the buffered client and the connection-layer optimisations below; pipelined Redis is compared in the next sections.

**`strict` ceiling under pipelining.** With 256 requests in flight, the writer only saw 4.4 operations per fsync. The cause was in the server: the claim went through a blocking call, so a connection's reader thread waited for the fsync of each claim, shard by shard, and serialised the connection. With `try_claim_async` (shard traversal by callbacks), the writer groups about 49 operations per fsync (mean fsync 5.1 ms instead of 4.4 ms) and `strict` goes from ≈ 940 to 7 056 jobs/s in the same configuration.

## 6. Redis with Lua scripts (early run)

*Historical – superseded by BENCHMARKS.md (a)/(c). Balanced figures and percentages are OBSOLETE for Balanced: measured before AD-4; do not compare with current numbers.*

Same protocol (8 connections, 30 000 jobs, 256 B, median of 3, macOS, SolidEngine defaults of the time: spin 0 µs — historical; current shard spin default is 100 µs adaptive). Three atomic Lua scripts: push deduplicated by id, claim with lease + fencing token + reservation number, conditional ack (reservation and token). Always a subset: no delays, no retries, no lease expiry. Targets `redis-lua`, `redis-lua-everysec`, `redis-lua-always`. Durabilities not equivalent; no crash test on the Redis side.

| window | simplified redis | redis-lua | redis-lua everysec | redis-lua always | SE memory | SE balanced (OBSOLETE) | SE strict |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 42 483 | 28 503 | 22 246 | 462 | 31 523 | 32 302 | 306 |
| 8 | 201 306 | 59 108 | 42 406 | 3 715 | 45 153 | 48 454 | 1 792 |
| 32 | 410 897 | 69 737 | 49 632 | 10 358 | 47 812 | 58 062 | 7 319 |

p99 at window 32: redis-lua 5.6 ms, everysec 7.8 ms, always 32 ms; SE memory 5.9 ms, balanced 5.6 ms (OBSOLETE), strict 57.5 ms. Server CPU per job (window 32, µs usr + sys): simplified redis ≈ 2, redis-lua ≈ 14, SolidEngine ≈ 90–115.

Reading (at the time): the simplified Redis workload overestimated the gap (÷ 6 as soon as Redis does the same work). Redis-lua stayed ahead of SolidEngine memory (+46 % at window 32); SolidEngine balanced exceeded redis-lua everysec (+17 %) (**OBSOLETE for Balanced**) and redis-lua always exceeded SolidEngine strict (+41 %, with a better p99). Gaps below 15 % unreliable. SolidEngine's CPU cost per job (≈ 6× Redis-lua) is the main point to reduce.

## 7. Simplified Redis comparison — historical reference (same window, TCP, 8 connections, 30 000 jobs, 256 B, median of 3)

*Historical – superseded. The balanced column is OBSOLETE for Balanced: measured before AD-4; do not compare with current numbers.*

Historical measurement, **before** the buffered client and connection-layer optimisations. Redis 8.x, no RDB. The Redis workload is **simplified** (`LPUSH`, `RPOPLPUSH`, `LREM`): no leases, no fencing, no dedup, no delays, no `max_attempts`. Guarantees not equivalent; a Lua-script Redis would be the fair comparison (not done at the time). Redis `always` probably uses `F_FULLFSYNC` on macOS (not verified). No crash test on the Redis side.

| window | redis | redis everysec | redis always | SE memory | SE balanced (OBSOLETE) | SE strict |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 42 718 | 35 931 | 464 | 30 972 | 31 269 | 321 |
| 8 | 212 444 | 156 188 | 3 570 | 39 012 | 43 455 | 2 063 |
| 32 | 365 696 | 243 373 | 13 817 | 42 835 | 50 224 | 7 359 |

Pipelined Redis is clearly ahead (≈ 8.5× SolidEngine memory at window 32). The balanced figures above do not exceed Redis: an earlier comparison with non-pipelined Redis was wrong.

## 8. Performance diagnostics (macOS arm64, 12 CPU) and spin ablation

*Historical. The "spin default 0 µs" statement is historical: current defaults are shard spin 100 µs (adaptive), writer spin 0, linger 0 (see CONFIGURATION.md).*

**Engine alone, no network** (`examples/engine_only.rs`, memory, one run, exploratory — not to be compared with Redis):

| connections × window | jobs/s |
|---|---|
| 1×1 | 48 989 |
| 1×32 | 508 422 |
| 8×8 | 328 094 |
| 8×32 | 415 477 |

The engine is not the bottleneck: the TCP server caps at ≈ 43–78 k jobs/s on the same pattern, with ≈ 80 % kernel CPU time (thread wake-ups, system calls).

**Connection-layer changes**: buffered reader (64 KB), writer grouping all ready responses into one `write`, and busy-waiting (spin) before sleeping, in the writer and in the shards. The bench client is also buffered (the old one did 3 `recv` per frame, hence biased against the engine): the gain from 47 k to 75 k jobs/s cannot be attributed to spin alone.

**Spin: default value 0 µs (historical).** Advanced variables (read once, capped at 100 µs, invalid value → default with a warning):
- `SOLID_ENGINE_SPIN_WRITER_US`, `SOLID_ENGINE_SPIN_SHARD_US`: spin budget in µs (0 = disabled).
- `SOLID_ENGINE_SPIN_BACKOFF` (0–6, default 2): after an unsuccessful spin, skips up to 2^n − 1 following spins; 0 = fixed spin.
- `SOLID_ENGINE_SPIN_STATS`: prints the counters `attempts`, `hits`, `skipped` on stderr.

Ablation (memory, 8×32, 240 000 jobs, fixed spin, median of 3; CPU in µs/job usr + sys):

| writer \ shard | 0 µs | 10 µs | 30 µs |
|---|---|---|---|
| 0 | 50 291 (17 + 68) | 53 349 (30 + 61) | 57 330 (43 + 51) |
| 10 | 57 622 (29 + 56) | 64 785 (36 + 45) | 65 667 (50 + 41) |
| 30 | 67 154 (40 + 42) | 69 484 (49 + 39) | 77 020 (52 + 32) |

Writer spin weighs more than shard spin; it trades kernel CPU for user CPU. Context switches are not measurable under macOS (`ps` does not expose them): the mechanism (wake-up cost) is inferred, not isolated.

Interleaved campaign (4 rounds, alternating orders, server restarted each run, medians; low load = 1 worker, ≈ 690 jobs/s):

| config | saturation jobs/s | p99 | CPU/job sat. | CPU/job low load | hit rate sat. / low |
|---|---:|---:|---:|---:|---|
| spin 0 (default at the time) | 51 941 | 6.2 ms | 80 | 136 | n/a |
| backoff 3 | 62 965 | 5.6 ms | 95 | 211 | 69 % / ~7 % |
| backoff 63 | 55 800 | 5.8 ms | 101 | 150 | 68 % / ~10 % |
| fixed 30 | 77 775 | 5.7 ms | 87 | 335 | 71 % / 8 % |

Spin is useful under load (hit rate ≈ 70 %) and almost entirely wasted at low load (6–10 %). No setting wins everywhere. CPU **at rest** (20 s, 0 or 8 idle connections): 0.10–0.15 % of a core for all configurations (`ps` resolution); spin costs nothing without activity. Return to rest after a burst not measured.

Reservations: 10 to 60 % variability between rounds, global atomic counters not compared to a version without instrumentation, no Linux. RSS (memory ≈ 30 MB, balanced ≈ 45 MB, Redis ≈ 8 MB) was not explained at the time and grew with the number of jobs (terminal jobs apparently kept) — see MEMORY.md for the later diagnosis.

Reproduction: `cargo build --release` in `solid-engine` and `benchmark_solid_engine`, then for example `SOLID_ENGINE_SPIN_WRITER_US=30 SOLID_ENGINE_SPIN_SHARD_US=30 benchmark_solid_engine --targets engine-memory --workers 8 --jobs 240000 --window 32 --repeats 3`; `BENCH_THINK_US=1000 … --workers 1 --window 2` for low load.

## 9. Honest reading (phase 5)

*Historical – the current reading is in BENCHMARKS.md (e).*

- **Throughput**: without persistence and without pipelining, SolidEngine did 0.63 to 0.83× Redis. The spec objective (+20 to +30 %) was **not reached** in this configuration. With the same window, pipelined Redis stays ahead.
- **Memory**: higher than Redis (objective not reached). The writer queue size (65 536 messages) was not tuned.
- **p99 latency at low load**: 158 to 163 µs, below the 5 ms objective.
- **`strict`**: the 5 000 jobs/s objective is reached only with pipelining (7 056 jobs/s, 8 connections, window 32). Without pipelining it stays limited by fsync (`sync_data` ≈ 3 to 5 ms on macOS, via F_FULLFSYNC): 981 jobs/s at 32 workers.
- **Claim wait**: an empty claim with `wait_ms > 0` creates a thread; a bounded wait scheduler would be preferable under heavy concurrency.
- **Not measured**: Redis Lua with delays, retries and lease expiry, Linux, a single workload (noop), no deferred jobs, retries, large payloads, multi-queue, context switches, latency of empty claims. At 512 workers the bench suffers `Connection reset` of unidentified cause.
- **Multiplexing tests** (`crates/solid-engine-server/tests/pipelining.rs`, 3 modes): out-of-order responses over 256 in-flight requests, and 24 abrupt disconnections with a limit of 4 connections (connection release). No memory-leak test. *The original statement "no loom / ThreadSanitizer tests" is outdated:* Loom model tests now exist for the SPSC lane and the directory sync (`crates/solid-spsc/tests/loom_spsc.rs`, `crates/solid-wal/tests/loom_dirsync.rs`); there is still no ThreadSanitizer run.
- **Durability boundary** (`crates/solid-engine-server/tests/durable_ack.rs`): in `strict`, no success while the fsync of the relevant shard is held; a failing fsync confirms nothing and leaves the shard in failure; one shard's fsync does not release another's responses; in `balanced` the response preceded the fsync (**this pre-dates AD-4**: since AD-4 a Claim is acknowledged only after its durable proof in balanced too). There is no explicit `durable_seq` counter: the guarantee is structural (responses travel in the shard's `Commit` and are released by its writer after the fsync).
- **Known engine limit**: the multi-shard claim scan is not atomic: under heavy contention a claim can return "empty" while a job has just been pushed (the bench retries).

Next steps (at the time): instrument the reactor network path, reduce exchanges between threads, profile the memory path (routing and mailboxes).

## 10. Linux (Docker Desktop), CPU topology, Redis Lua and experimental reactor

*Historical – Linux under Docker Desktop (LinuxKit VM, 12 CPU shared with macOS), not native Linux; superseded where BENCHMARKS.md gives macOS figures.*

Environment: container `rust:1-bookworm` in Docker Desktop, Memory mode, claim affinity A2, generator pinned on CPU 0–5, server on CPU 6–7 (`taskset`). Medians of 3 interleaved passes. CPU is that of the server process (`/proc`). Scripts: `benchmark_solid_engine/scripts/` (`pin_server.sh`, `pin_redis.sh`, `campaign_redis.sh`, `thread_cpu.py`, `perf_attach.sh`).

**Effect of the number of allowed CPUs** (2×32, 80 000 jobs/s imposed): 2 CPU ≈ 20.6 µs/job, 6 CPU ≈ 30, 12 CPU ≈ 33. CPU identity (neighbouring or distant pairs) has no measurable effect; the topology exposed by the VM is flat. Migrations (≈ 0.03–0.15/job) and context switches do not follow this overhead. Mechanism not identified.

**SolidEngine (Memory) vs Redis Lua** (no AOF; Redis Lua without delays, retries or lease expiry, hence fewer guarantees):

| Config | Target | Redis Lua | SolidEngine |
|---|---|---|---|
| 2×32 | saturation | 75 k jobs/s, 13.3 µs/job | 175–219 k jobs/s, 8–10 µs/job |
| 2×32 | 50 k | 19.9 µs/job | 28.7 µs/job |
| 2×32 | 80 k | 67 k reached, 14.8 µs/job | 80 k, 20.6 µs/job |
| 8×8 | saturation | 61 k jobs/s, 16.2 µs/job | 143 k jobs/s, 13.6 µs/job |
| 8×8 | 50 k | 19.6 µs/job | 31.4 µs/job |
| 8×8 | 80 k | 53 k reached, 18.7 µs/job | 80 k, 22.4 µs/job |

SolidEngine wins at maximum throughput (×2.3 to ×2.9, with ≈ 2 cores against ≈ 1 for Redis) and holds 80 000 jobs/s where Redis saturates. At moderate load, Redis uses less CPU per job: **SolidEngine does not beat it on this criterion**. CPU/job at saturation is not representative of a moderate load.

**Experimental reactor** (`SOLID_ENGINE_REACTORS=N`, Linux, TCP, off by default, `src/reactor.rs`): N epoll threads multiplex connections instead of one reader and one writer per connection. No idle timeout; rare requests handled in a dedicated thread; test suite not run with the flag.

| 8×8, µs CPU/job | current | 1 reactor | 2 reactors |
|---|---|---|---|
| 50 k jobs/s | 32.3 | 26.5 | 30.6 |
| 80 k jobs/s | 22.9 | 18.9 | 22.2 |
| max throughput (window 8) | 139 k | 92 k | 109 k |

Breakdown at 50 k: current reader 9.8 + writer 12.0 + shards 9.5; 1 reactor network 16.6 + shards 9.1; 2 reactors network 19.2 + shards 11.0. The single-reactor gain (≈ −18 %) comes from the network; with 2 reactors the shards cost more (mechanism not identified). The target threshold (−30 %) is not reached and maximum throughput regresses: the reactor is not adopted.

Single-reactor profile (`SOLID_ENGINE_REACTOR_STATS=file`, thread CPU per segment, 8×8, 50 k jobs/s, 3 passes; instrumentation adds ≈ 2 µs/job, not subtracted): `write` 5.1–5.2 µs/job (≈ 1.1 write/job, ≈ 4.7 µs per call, 2.7 responses per write), submission to shards 4.9, decoding 2.6, `read` 2.2 (≈ 1.15 read/job, ≈ 2.6 frames per read), response retrieval and encoding 0.65, `epoll_wait` 0.55; 16.0 µs attributed out of 19.2 measured with profile. Each job exchanges 3 requests and 3 responses (push, claim, ack): system calls (≈ 7.4 µs) weigh nearly half of the network path and are little amortised at this rate.

## 11. Coordination with shards and spin — negative result

*Historical. The conclusion "kept at 0 (default)" is superseded: the current default shard spin is 100 µs adaptive (see CONFIGURATION.md and section 14); this result was obtained in a 2-CPU Docker VM.*

`strace -f` (throughput strongly degraded, indicative): the reactor emits `FUTEX_WAKE` (≈ 0.8 per request) and shards `FUTEX_WAIT`, no notable `EAGAIN`. Without ptrace, at 50 k jobs/s (8×8, R=1, counters): 3.04 commands, 1.25 batch and 1.25 effective wake-up per job, i.e. ≈ 2.4 commands per wake-up; each batch ends with a blocking wait. `mpmc::Sender::try_send` notifies only if a receiver is registered (`SyncWaker::is_empty`): notification is already conditional.

Shard spin (`SOLID_ENGINE_SPIN_SHARD_US`), 8×8, R=1, 50 k jobs/s, server CPU 6–7, generator CPU 0–5, 3 interleaved passes, counters enabled (their overhead, ≈ +1.3 µs/job, makes these values not comparable to the 25.8 µs of the non-instrumented reference; compare only within the series):

| Shard spin | total CPU µs/job | shard CPU µs/job | wake-ups/job | p99 |
|---|---|---|---|---|
| 0 µs | 27.1–27.3 | 10.8–11.4 | 1.00–1.14 | 3.6 ms |
| 20 µs | 30.6–30.8 | 14.8–14.9 | 0.75–0.89 | 3.65–3.7 ms |
| 50 µs | 32.7–32.9 | 18.9–19.5 | 0.29–0.36 | 4.0–4.1 ms |
| 100 µs | 34.6–34.7 | 20.9–21.3 | 0.07–0.11 | 6.9–8.6 ms |

Spin reduces wake-ups (up to −90 %) but raises CPU/job by ≈ 13 %, 21 % and 27 %, and degrades p99 at 100 µs. In this configuration (2 CPU, VM), avoiding wake-ups by busy-waiting costs more than the avoided wake-ups; it was kept at 0 (default at the time). This does not establish that wake-ups are free, nor that no other synchronisation reduction is possible. Next lead: coalescing reactor `write`s (≈ 1.1 write/job, ≈ 5 µs/job), preceded by an observation without behaviour change.

## 12. Zero-Dispatch (prototype, Memory, 1 shard)

*Historical – experimental, Linux only, off by default, no adoption decision.*

Floor of a directly-called shard (`cargo run --release -p solid-engine-core --example shard_floor`, one thread, no WAL or channel, 256 B): ≈ 0.83 µs/job for push + claim + ack, against 9.1–9.7 µs/job of shard-thread CPU measured in the server. About 8.9 µs/job is therefore not shard work (channel, wake-ups, callbacks, response queue).

Prototype: `SOLID_ENGINE_REACTORS=1 SOLID_ENGINE_REACTOR_DIRECT=1` (Linux, Memory only, 1 shard, off by default). The network thread owns its own `Shard` and executes push/claim/ack/nack/extend directly, without channel. Not supported at the time: WAL, claim with wait (`wait_ms`), claim partition, rare requests, several shards. The classic path is unchanged when the flag is absent.

8×8, 1 shard (`BENCH_SHARDS=1`), window 8, medians of 3 interleaved passes, server CPU 6–7, generator CPU 0–5, Docker Desktop VM:

| Measure | R=0 | R=1 | Direct |
|---|---|---|---|
| CPU/job at 50 k | 29.3 | 22.6 | 14.3 |
| CPU/job at 80 k | 20.8 | 16.3 | 10.9 |
| saturated throughput | 134.5 k | 130.7 k | 184.8 k |
| saturated CPU/job | 13.4 | 11.1 | 5.3 |
| p50 at 50 k | 443 µs | 357 µs | 138 µs |
| p99 at 50 k | 3.5 ms | 3.6 ms | 3.6 ms |

In 1×64: 19.2 / 19.3–20.4 / 11.0 µs/job at 50 k. p99 at 50 k is dominated by the generator in all variants. Reservations: 1 shard only (not comparable to the 143.6 k of multi-shard 8×8), missing features may contribute to the gain, a single VM, several owner threads and routing not tested.

Other negative results: a reactor response drain delay (`SOLID_ENGINE_REACTOR_DRAIN_US`, 0 by default) drops throughput to ≈ 19 k jobs/s from 50 µs (p50 3 ms); `perf record -e cpu-clock` in the VM does not resolve kernel symbols (script `benchmark_solid_engine/scripts/native_profile.sh` ready for native Linux, not run).

### With WAL (balanced, strict)

*Balanced rows: OBSOLETE for Balanced: measured before AD-4; do not compare with current numbers. Strict rows remain a Docker Desktop observation.*

Direct mode also owns the shard's WAL: responses are released after `flush` (balanced) or after fsync (strict, from the WAL thread). Same protocol: 1 shard, 8×8, server CPU 6–7, generator CPU 0–5, 3 interleaved passes (R=0 vs direct, Docker Desktop).

| Mode | Measure | R=0 | Direct |
|---|---|---|---|
| balanced (OBSOLETE) | CPU/job at 50 k | 30.0–30.7 µs | 20.9–21.6 µs |
| balanced (OBSOLETE) | p50 at 50 k | 372–526 µs | 213–235 µs |
| balanced (OBSOLETE) | saturation | 122–133 k/s (13.3–14.3 µs/job) | 146–156 k/s (7.2–7.6 µs/job) |
| strict | CPU/job at 50 k | 25.5–26.4 µs | 12.9–15.0 µs |
| strict | throughput reached (target 50 k) | 27.7–28.5 k/s | 30.9–34.6 k/s |
| strict | saturation | 31.9–35.1 k/s | 34.5–34.9 k/s |

In strict, the ceiling (~35 k jobs/s) is set by fsync, not the network: only CPU/job drops. Reservations: Docker Desktop, VM fsync not representative of a native disk, claim with wait and rare requests not covered, test suites not run with the flag.

### Functional equivalence (step 2)

Direct mode now handles `Ping`, `Cancel`, `GetJob`, `GetQueueStats`, as well as `ClaimNextJob` with `wait_ms` and `WaitForJob`: waits are parked without blocking the thread, woken on the next loop turn and expired by deadline. An orphan wait (client gone) can reserve a job, which returns after the lease expires (as on the classic path, at-least-once).

The Unix socket is served by the same reactor as TCP (same command handling, `reactor::Stream`). Limit: a single shard. The tests `integration`, `pipelining`, `durability` (including the SIGKILL in Strict) and `fault` pass with `SOLID_ENGINE_REACTORS=1 SOLID_ENGINE_REACTOR_DIRECT=1`, with 1 shard forced by the tests; `claim_affinity` and `durable_ack`, which require several shards, do not apply.

Memory non-regression (1 shard, 8×8, 3 passes): 14.3–14.4 µs/job and p50 154–182 µs at 50 k; saturation 154–167 k jobs/s (6.0–6.3 µs/job). Same reservations: Docker Desktop, Redis Lua without leases or retries, no native Linux.

WAL non-regression after step 2 (direct, 3 passes): balanced (OBSOLETE) 19.9–20.5 µs/job at 50 k, saturation 141–143 k/s (7.8–8.1 µs/job); strict 15.5–16.0 µs/job at 50 k, 31.7–32.2 k/s (fsync ceiling). The `fault` test (WAL I/O errors) passes in direct mode. Strict is slightly above previous measurements (12.9–15.0 µs) and balanced saturation slightly below (146–156 k/s): modest gap, to confirm with more passes.

### Several owner threads (multi-shards)

With `SOLID_ENGINE_REACTORS=1 SOLID_ENGINE_REACTOR_DIRECT=1`, one reactor is created per shard (the number of reactors follows `engine.shards`). Reactor i owns shard i and its WAL: one shard's `fsync` never releases another's response. A command for another shard goes through its owner's mailbox (same `Cmd`, same `apply_cmd` as the classic path), with `eventfd` wake-up; the response returns to the originating reactor. The `eventfd` must be drained before `Mailbox::apply`, otherwise a concurrent send is lost until the timeout. `durable_ack` and `claim_affinity` pass in direct mode; the whole suite passes in classic and direct (4 shards).

Memory, 8×8, 3 interleaved passes, `BENCH_PARTITION=1`, `SOLID_ENGINE_CLAIM_AFFINITY=1`:

| Shards | CPU/job at 50 k, R=0 | CPU/job at 50 k, direct | Saturation R=0 | Saturation direct |
|---|---|---|---|---|
| 2 | 29.3–30.2 µs | 21.9–23.3 µs | 129–143 k/s | 169–195 k/s |
| 4 | 31.5–32.1 µs | 22.7–29.2 µs | 132–151 k/s | 146–175 k/s |

p50 at 50 k is 157–335 µs in direct vs 274–476 µs in R=0; p99 (≈ 3.6 ms) unchanged.

Reservations: a first batch gave a bimodal saturated throughput (18–85 k jobs/s). It was not reproduced over 35 later passes, and a lost-wake-up detector reported nothing; the cause remains unestablished (VM noise possible). The gain at 4 shards is smaller and more variable than at 2. Docker Desktop, no native Linux.

With WAL (2 shards, 8×8, 3 interleaved passes):

| Mode | CPU/job at 50 k, R=0 → direct | Saturation, R=0 → direct |
|---|---|---|
| Balanced (OBSOLETE for Balanced: pre-AD-4) | 31.6–33.2 → 27.9–30.3 µs | 124–128 k → 155–164 k/s |
| Strict | 29–37 → 23–30 µs | 24.1–24.7 k → 24.9–25.6 k/s |

Balanced: CPU gain of about 10 %, saturated throughput +25 to 30 %. Strict: the VM's `fsync` caps throughput at ≈ 25 k jobs/s, so 50 k is never reached (21–24 k actual) and CPU/job are not comparable at equal load; the throughput gain (2 to 5 %) is small. Docker Desktop `fsync` is not representative of a native disk; 4 shards with WAL not measured.

## 13. Network defaults: claim affinity and writer `yield` (macOS, multi-connection)

*Historical – measured with window 8 before the spin default; superseded by BENCHMARKS.md (a).*

`SOLID_ENGINE_CLAIM_AFFINITY` and `SOLID_ENGINE_WRITER_YIELD` are now **on by default** (`=0` to disable). Measurement (macOS arm64, 4 shards, Memory, `BENCH_PARTITION=1`, window 8, 60 000 jobs, median of 3):

| workers | Redis Lua | before | after |
|---:|---:|---:|---:|
| 1 | 40 340 | 10–14 k (historical README, window 1) | 62 417 |
| 8 | 59 813 | 48 485 | 67 034 (+12 %) |
| 32 | 60 849 | 39 878–43 858 | 51 359 (−16 %) |

Reservations: SolidEngine stays behind Redis Lua at 32 workers (64 reader/writer threads on 12 CPU, `sys` ≈ 70 µs/job against ≈ 3 for Redis); one comparison run per configuration, a common client probably limits both targets around 60 k jobs/s.

## 14. Relaunch Redis / Redis Lua / SolidEngine (macOS arm64, 4 shards, window 8)

*Historical – superseded by the 8 December relaunch (BENCHMARKS.md (a)). **The balanced column and the +46 % / +41 % / +55 % percentages are OBSOLETE for Balanced: measured before AD-4; do not compare with current numbers.***

Defaults at the time: claim affinity, writer `yield` and shard busy-wait of 100 µs (`SOLID_ENGINE_SPIN_SHARD_US`, `0` to disable; adaptive, it switches off after failures). `BENCH_SHARDS=4 BENCH_PARTITION=1`, 60 000 jobs, 256 B, median of 5 runs. Redis without persistence; `redis` = simplified scheme (LPUSH/RPOPLPUSH/LREM), `redis-lua` = atomic scripts (lease, fencing).

| workers | redis | redis-lua | SE memory | SE balanced (OBSOLETE) |
|---:|---:|---:|---:|---:|
| 1 | 92 046 | 41 216 | 61 754 (+50 %) | 60 172 (+46 %) |
| 8 | 226 390 | 58 790 | 71 984 (+22 %) | 82 979 (+41 %) |
| 32 | 244 526 | 59 917 | 62 040 (+4 %) | 93 110 (+55 %) |

Percentages are relative to redis-lua. Before the busy-wait (previous campaign): memory 57 976 / 67 351 / 50 526, balanced 60 415 / 76 886 / 76 091 (OBSOLETE); memory at 32 workers was at −18 % because, being faster than balanced, the shard went back to sleep at each command (wake-ups, `sys` ≈ 71 µs/job).

Cost: CPU/job at 8 workers, usr 49 µs (memory) against ≈ 14 for redis-lua, sys 38–42 against ≈ 3; total CPU per job is therefore **clearly higher** than Redis. The `+4 %` of memory at 32 workers is within noise. Against the simplified Redis (no leases or fencing), SolidEngine stays behind (×0.25 to ×0.7). Reservations: run-to-run variability of 10 % or more, busy-wait CPU cost at rest not measured, no native Linux.

## 15. Full relaunch of 8 December (macOS arm64, 12 CPU, corrected bench, under `caffeinate -i`)

*The tables of this relaunch are the current results and live in [BENCHMARKS.md](BENCHMARKS.md) (sections a, b, c, d). Only the elements that are not repeated there are kept here.*

Same server (`main` + `due = None`, not committed, sha256 `0a72bd17…16ce`), same machine, 14:37 → 16:08, 27 bench runs, median of 3 repetitions except P2 (5) and P4 (1 per round, 3 rounds). No ACK error, no panic, no system sleep during the campaign (`pmset -g log`).

Honest reading: Hyperlane in `memory` approaches Redis (0.93–1.00× at 1 worker, 0.80–0.86× at 8); `balanced` stays limited by the durable proof of each `Claim` (AD-4, a `F_FULLFSYNC` of 3.5 to 4 ms on macOS): ≈ 0.02–0.05× Redis in phase 5, ≈ 0.014× in Hyperlane at 1 worker. Against durable Redis `always`, `engine-strict` reaches 0.75× (window 1), 0.37× (window 8) and 0.48× (window 32). The `due = None` gain (+32 % measured on instrumented binaries, 4 947 → 6 529 jobs/s, Hyperlane balanced, window 1000) is an experimental observation; no full A/B comparison on ordinary binaries. Reservations: macOS only (native Linux not qualified), a single machine, ±10 % noise, P4 results at a single run per round.
