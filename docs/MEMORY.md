# Memory: retention, sizing and optimisation history

> **Note.** The measurements below come from distinct historical campaigns (different hosts, topologies, modes, job counts and binaries). They must not be read as a single configuration, and numbers from different tables must not be compared with each other unless the text says so.

## 1. Overview and current defaults

A completed job leaves a `Done` entry for `jobs.completed_retention_ms` (60 000 ms by default). The entry is used for:

- deduplication of a replayed `PushJob`;
- `GetJob`;
- fencing checks.

Redis, in the benchmark harness, deletes the job at `LREM` and keeps nothing, so RSS figures are **not comparable like for like**.

Current defaults of the `done` table (Cargo features, `solid-engine-core` and `solid-engine-server`):

| Feature | Default? | Meaning |
|---|---|---|
| `split-done` | **yes** (`default = ["split-done"]` in both crates) | `done` table split into 64 independent sub-tables; implies `dense-done` |
| `dense-done` | enabled through `split-done` | open-addressing dense table (`done_table.rs`), not partitioned if used alone |
| neither (`--no-default-features`) | no | standard `HashMap` |

Compile-time fallbacks: `--no-default-features --features dense-done` (non-partitioned dense table) or `--no-default-features` (`HashMap`). There is no start-up switch.

Other retention-related facts that are current:

- terminal jobs live in a compact `Done` table (40-byte entry + 16-byte key = 56-byte slot);
- retention uses 128 ms slices (`BTreeMap<slice, VecDeque<id>>`, 16 bytes per job);
- the exact purge date is stored in `Done`;
- after a `done` shrink completes, a dedicated `trim` thread calls `malloc_trim(0)` (glibc only), at most once per second.

## 2. Sizing rule of thumb

Measured cost (Linux/Docker, 4 shards, 2 M jobs, balanced, `max_jobs_per_shard` = 10 M in the benchmark): ≈ 100 bytes per retained job.

| Part | Bytes per job | Origin |
|---|---:|---|
| `Done` table | ≈ 77 | 40-byte entry + 16-byte key (56-byte slot) ÷ fill factor ≈ 73 % (3/4 cap) |
| Retention queue | ≈ 24 | 16-byte id per slice, including `VecDeque` capacity |

Steady-state order of magnitude: **memory ≈ sustained throughput × `completed_retention_ms` × ≈ 100 bytes** (excluding active jobs, payloads and the allocator). Theoretical example, not measured at this scale: 700 k jobs/s for 60 s is ≈ 42 M entries, i.e. ≈ 4.2 GB.

### Interplay with `limits.max_jobs_per_shard`

`limits.max_jobs_per_shard` (1 000 000 by default) also bounds this volume, because `Done` entries count towards the limit. Beyond it, `PushJob` returns `Overloaded` ("shard job limit reached"). With the default value, 4 shards and 60 s retention, sustained throughput is therefore capped at ≈ 4 M / 60 s ≈ 67 k jobs/s.

The benchmark throughput figures (500 k to 730 k jobs/s) are **bursts of 2 M jobs with the limit raised to 10 M per shard**, not a steady state with default settings. For a high sustained rate, either raise the limit and size memory accordingly, or shorten retention (which shrinks the replay deduplication window).

Caveats: one run per configuration; Docker Desktop VM; the large-scale extrapolation assumes ≈ 100 bytes per job remains representative.

## 3. RSS lifecycle and allocator behaviour

RSS lifecycle (balanced, 2 producers, 512 credits, 2 M jobs, one run per configuration, indicative values):

| Configuration | Stable RSS after load | Peak (`VmHWM`) | Live data (`malloc_in_use`) |
|---|---:|---:|---:|
| Server started, no jobs | 4–18 MB | — | — |
| memory | 203 MB | 203 MB | ≈ 200 MB (including mmapped tables) |
| balanced | 381–428 MB | 713–759 MB | ≈ 200 MB, + 184–253 MB freed but retained by glibc |
| balanced, 2 s retention | 248 MB after purge | 638 MB | 3 MB, + ≈ 435 MB free on the glibc side |

RSS therefore does not drop after entries expire: the glibc allocator keeps freed pages (transient snapshot and WAL buffers, tables). This is not a leak.

Diagnostic trial, no code change: `MALLOC_MMAP_THRESHOLD_=262144` brings balanced down to 244 MB RSS (peak 580 MB) at unchanged throughput (712 k jobs/s), on a single run; `MALLOC_ARENA_MAX=1` collapses throughput (118 k jobs/s). Neither setting is enabled by default.

Later work (section 5.9) addresses idle RSS with `malloc_trim(0)`; see those sections for numbers and their limits.

## 4. Optimisation history (summary table)

Each row comes from a separate campaign; see the detailed sections for setup and caveats. "Direct" and "classic (R=0)" are SolidEngine modes of the benchmark; Redis Lua is the harness's script-based Redis.

| Step | Campaign | Result (RSS unless stated) |
|---|---|---|
| Baseline, RSS under load | 50 k jobs/s, 8×8, 4 shards, 1 M jobs, retention 60 s | 354–360 MB (classic) / 354–358 MB (direct); Redis Lua 16.1–16.2 MB (≈ 350 bytes/job) |
| Retention shortened | same, 1 M jobs, direct | 348–358 MB (60 s) → 62–63 MB (1 s) |
| Stale lease heap fixed | same, 1 M jobs, 60 s | ≈ 354–366 / ≈ 354 MB → ≈ 303 / ≈ 300 MB (R=0 / direct) |
| Compact `Done` table | same, 1 M jobs, 60 s | ≈ 303 / ≈ 300 MB → 175.4–175.6 / 172.5–172.6 MB (R=0 / direct) |
| Slice-based retention | direct, 1 M jobs, 60 s | 172.5–172.6 MB → 155.5–157.4 MB |
| Diagnostic with `mem_report` | Zero-Dispatch, 4 shards, Memory, 50 k jobs/s, 1 M jobs, 60 s | 157.3 MB final RSS; ≈ 140 bytes/job estimated for table + retention |
| Redis with 60 s retention (comparison) | same setup, 3 interleaved passes | Redis Lua, 60 s trace: 450.5 MB vs SolidEngine direct 157.3–157.5 MB |
| Slot 64 → 56 bytes | same setup, 3 passes | 157.3–157.5 MB → 135.6–136.1 MB (−13.5 %) |
| Dense `done` table (`dense-done`) | interleaved A/B, 4 passes | hashbrown 56 B: 135.9–136.2 MB → dense 56 B: 103.1–106.0 MB (≈ −24 %) |
| `split-done` (default) | 1 M jobs; churn 20 M | 103–105 MB → 114–116 MB at 1 M (+10 %); max rehash pause 2.8–8.2 ms → 0.22–0.76 ms (1 M), 31–35 ms → 0.6–0.75 ms (20 M churn) |
| Memory after purge (split-done) | 3 cycles in the same process | idle RSS 37.8 / 62.1 / 59.8 MB (no trim) |
| `malloc_trim(0)` after shrink | 4 cycles in the same process | idle RSS 5.6 / 5.7 / 17.2 / 7.2 MB |
| Coordinated trim (dedicated thread) | 3 cycles, 4 shards | idle RSS 5.7 / 6.3 / 5.8 MB; 12 trims, max 7.1 ms |

Chronology note: the "RSS under load" series (sections 5.1 to 5.4) predates the `mem_report` diagnostic series (sections 5.5 onwards). Its before/after values chain from one section to the next, but the later series uses a different instrumented setup and 1 M-job figures should only be compared within a series.

## 5. Detailed history

### 5.1 RSS under load

Campaign: 50 k jobs/s, 8×8, 4 shards, 3 interleaved passes, server RSS read **once at the end of the run** (`ps`), Docker Desktop VM.

| Jobs | Redis Lua | SolidEngine classic (R=0) | SolidEngine direct |
|---|---|---|---|
| 300 000 | 16.4 MB | 109–110 MB | 102–107 MB |
| 1 000 000 | 16.1–16.2 MB | 354–360 MB | 354–358 MB |

SolidEngine grows linearly with the number of processed jobs (≈ 350 bytes/job) while Redis stays flat; direct mode does not change the footprint. The ≈ 28 MB quoted earlier only held for a small number of jobs.

Cause: retention of completed jobs (`jobs.completed_retention_ms`, 60 s by default) is longer than the run (≈ 20 s), so nothing is purged. Test (direct, 1 M jobs, 3 passes, benchmark variable `BENCH_RETENTION_MS`):

| Retention | RSS |
|---|---|
| 60 s (default) | 348–358 MB |
| 1 s | 62–63 MB |

Steady-state footprint is therefore bounded by throughput × retention × ≈ 350 bytes, which is a tuning knob, not a leak. Even with 1 s, SolidEngine stays at ≈ 62 MB against ≈ 16 MB for Redis: memory is **not** an advantage of SolidEngine. The benchmark's Redis Lua deletes completed jobs, with no leases or retries.

Caveats: no initial RSS and no peak (one end-of-run measurement); the remaining ≈ 62 MB (base, buffers, fragmentation, in-flight jobs) is not broken down; 50 k jobs/s only; one payload size. Next step noted at the time: sample RSS during the run and break down base memory.

### 5.2 Stale lease heap (fixed)

Diagnostic (`SOLID_ENGINE_MEM_STATS=1`, classic, 1 M jobs, 1 s retention): the lease heap held one entry per job, never removed at ACK (lazy deletion), so ≈ 250 k entries per shard until the lease expired (30 s), ≈ 45 MB. Fix in `shard.rs`: amortised compaction of the heap when it exceeds 2× its size after the last compaction (+ 4096). Core tests and the integration suite are green in classic and direct modes.

RSS after 1 M jobs (50 k jobs/s, 8×8, 4 shards, 3 passes):

| Retention | Before (R=0 / direct) | After (R=0 / direct) | Redis Lua |
|---|---|---|---|
| 1 s | ≈ 67 / ≈ 62 MB | 25.3–25.7 / 22.8–23.0 MB | ≈ 16 MB |
| 60 s (default) | ≈ 354–366 / ≈ 354 MB | ≈ 303 / ≈ 300 MB | ≈ 16 MB |

Remaining: with default retention, ≈ 300 bytes per completed job (128-byte `Job` entry with its key, hash table slack, 32-byte retention heap entry). Redis deletes jobs at ACK; SolidEngine keeps them for deduplication and `GetJob`. Not done at that point: compact table for terminal jobs. CPU/job was not compared in interleaved before/after passes (values at 50 k: R=0 31–32 µs, direct 23–27 µs, within the earlier range).

### 5.3 Compact table for completed jobs

A terminal job leaves the active jobs table (`Job`, 128 bytes + key) for a `Done` table (48 useful bytes: channel, state, priority, attempts, fencing, dates, payload length; no payload, lease or reservation). Deduplication, `get`, `cancel`, the per-shard job limit and reservation validation read both tables; the snapshot format is unchanged. Only observable difference: `lease_deadline` is 0 in `GetJob` of a completed job. Core tests and integration suite green in classic and direct modes.

RSS (50 k jobs/s, 8×8, 4 shards, 3 interleaved passes, one end-of-run measurement):

| Jobs / retention | Before (R=0 / direct) | After (R=0 / direct) | Redis Lua |
|---|---|---|---|
| 300 k / 60 s (default) | ≈ 108 / ≈ 104 MB | 57.7–58.4 / 54.6–55.9 MB | 16.4 MB |
| 1 M / 60 s (default) | ≈ 303 / ≈ 300 MB | 175.4–175.6 / 172.5–172.6 MB | 16.1 MB |
| 1 M / 1 s | 25.3–25.7 / 22.8–23.0 MB | 17.2–17.6 / 14.7–15.0 MB | 16.1 MB |

Throughput held at 50 k jobs/s everywhere; CPU/job at 50 k: R=0 31.6–32.0 µs, direct 22.7–25.9 µs (range unchanged; no interleaved before/after passes for this point).

Reading: with 1 s retention, direct mode (14.7–15.0 MB) drops below Redis Lua (≈ 16 MB), but Redis deletes jobs at ACK and keeps neither deduplication nor `GetJob` after completion: not an equivalent comparison. With default retention (60 s), SolidEngine stays at ≈ 172 MB after 1 M jobs (≈ 11× Redis); ≈ 170 bytes per retained job (`Done` entry + hash table slack + 32-byte retention heap entry). Not done at that point: time-wheel purge (removes the heap), denser open-addressing table, shorter default retention. RSS measured once at the end of the run, Docker Desktop VM.

### 5.4 Slice-based retention (instead of a heap)

The retention heap (32 bytes per job) is replaced by 128 ms slices (`BTreeMap<slice, VecDeque<id>>`, 16 bytes per job); the exact purge date is stored in `Done` (no size cost: it fits in padding). A job is never purged before its deadline; with out-of-order deadlines inside one slice, purge may be delayed by at most one slice. Snapshot and WAL unchanged; new exact-expiry-after-restore test; 15 suites green in classic and direct modes.

Direct RSS (50 k jobs/s, 8×8, 4 shards, 60 s retention, 3 passes):

| Jobs | Before | After | Redis Lua |
|---|---|---|---|
| 300 k | 54.6–55.9 MB | 43.1–43.3 MB | 16.4 MB |
| 1 M | 172.5–172.6 MB | 155.5–157.4 MB | 16.1 MB |

Gain ≈ −9 % at 1 M jobs (≈ 157 bytes per retained job): far from removing the 172 MB, since the `Done` table and its slack remain. Throughput held at 50 k jobs/s; p99 ≈ 3.5 ms unchanged; CPU/job 23.6–28.8 µs (against 22.7–25.9 before): possibly noise, not settled without interleaved before/after passes. SolidEngine remains ≈ 10× Redis with default retention. Suggested next step, only if pursued: open-addressing table for `Done`.

### 5.5 Completed-jobs memory diagnostic (1 M jobs, 60 s retention)

`SOLID_ENGINE_MEM_STATS=1` prints every 5 s, per shard, `mem_report` (entries, capacities, structure sizes) and, for the process, `mem_process` (RSS, glibc allocated/free/mmapped bytes). Measurement: Zero-Dispatch, 4 shards, Memory, 50 k jobs/s, 1 M jobs, 1 pass, final RSS 157.3 MB.

| Item (per shard, end of run) | Value | ×4 shards |
|---|---|---|
| Completed entries | ≈ 250 000 | ≈ 1 M |
| `done` table capacity | 458 752 slots (54 % used) | |
| Slot (u128 key + 48-byte `Done`) | 64 B | |
| Estimated `done` table (capacity × 65 B) | 29.8 MB | ≈ 119 MB |
| Retention (157 slices, capacity 320 512 ids × 16 B) | 5.1 MB | ≈ 20.5 MB |
| Estimated total | ≈ 35 MB | ≈ 140 MB |

Process: RSS 164.9 MB; glibc: 136 MB mmapped (the large tables), 22 MB allocated in the arena, 5 MB free and retained. The allocator therefore retains almost nothing: the ≈ 157 MB is live data, not fragmentation or a leak.

Findings (measured):

- ≈ 119 B of table + ≈ 20 B of retention per completed job, i.e. ≈ 140 B of the ≈ 157 B of RSS per job;
- the table is 54 % full: a hash table's capacity doubles in steps (524 288 slots for 250 000 entries, growth threshold 229 376). RSS therefore moves in steps with the number of entries retained per shard; another job count would give another bytes/job ratio.

Ideas at that point (not implemented, estimates to be validated by measurement): open-addressing table with higher fill and no doubling steps; shrink the slot from 64 to 48 B by compressing `Done` (relative u32 timestamps); store retention ids as hash-only u64 only if deduplication remains exact (to avoid: collision risk). Redis Lua does not keep these entries; a fair comparison needs a Redis scenario with one key per completed job (`SET job:<id> EX 60`), not done at that point (see the next section).

### 5.6 Redis with 60 s retention (closer guarantees)

Until then Redis deleted the job at ACK. Variant `BENCH_REDIS_RETAIN=60`: the ACK keeps `job:<id>` with its state (`s=d`) and payload size (`n`), deletes the payload and the reservation, then `EXPIRE 60`. Deduplication (`EXISTS`) stays valid for 60 s. Measurement: 1 M jobs, 50 k jobs/s requested, 8×8, Redis on CPUs 6-7, 3 interleaved passes (Docker Desktop).

| | Actual throughput | p50 | p99 | RSS | CPU/job |
|---|---|---|---|---|---|
| Redis Lua, delete at ACK | 49 984–49 987 jobs/s | 639–661 µs | 3.4–3.65 ms | 16.2 MB | 19.6–19.7 µs |
| Redis Lua, 60 s trace | 45 358–46 671 | 1.31–1.35 ms | 2.1–2.2 ms | 450.5 MB | 21.4–22.1 µs |
| SolidEngine direct, 4 shards, 60 s | 49 987 | 178–202 µs | 3.5–3.6 ms | 157.3–157.5 MB | 25.3–28 µs |

Reading: with a trace kept for 60 s, Redis uses ≈ 2.9× more RAM than SolidEngine (450 vs 157 MB) and does not sustain the requested 50 k jobs/s (45–47 k). Its CPU/job is lower, however (≈ 21–22 vs 25–28 µs). Redis alone stays at 16 MB if it deletes at ACK.

Caveats: the Redis trace (2-field hash + expiry) does not reproduce all of `GetJob` (channel, priority, max attempts, fencing, timestamps). Key counts were checked on two extra passes right after the load: `DBSIZE` = 1 000 002 (1 M traces + 2 counter keys), `used_memory` ≈ 450.1 MB (≈ 450 bytes per trace), TTL of a randomly drawn key = 38 and 50 s (> 0, no premature expiry); on the SolidEngine side `mem_report` totals ≈ 999 800 retained completed jobs. RSS is only measured at the end of the run; Docker Desktop, not native Linux; single-threaded Redis against 4 SolidEngine shards.

### 5.7 `done` slot: 64 → 56 bytes

A `Done` was 48 B with no recoverable padding (4 × u64, 3 × u32, u16, 2 × u8); with a u128 key (alignment 16) the slot was 64 B. Two lossless changes:

- the key is a `[u64; 2]` (alignment 8);
- `created_at` and `scheduled_at` are stored as u32 offsets below `purge_at` (`Done` = 40 B). When an offset exceeds `u32::MAX − 1` ms (≈ 49.7 days) or the timestamp is later than `purge_at` (job scheduled very late then cancelled), both exact values go to a side table `wide` (freed at purge): no precision loss, snapshots and WAL unchanged.

Tests: `done_slot_is_56_bytes`, offset bounds (`u32::MAX − 1` compact, `u32::MAX` side table), out-of-range jobs exact via `get`, snapshot/restore and purge (14 core tests, 16 suites in the three modes).

Measurement (Zero-Dispatch, 4 shards, Memory, 50 k jobs/s, 1 M jobs, 60 s retention, 3 passes): 56 B slot confirmed by `mem_report` (table capacity unchanged: 458 752).

| | Before | After |
|---|---|---|
| RSS | 157.3–157.5 MB | 135.6–136.1 MB (−13.5 %) |
| Throughput | 49 987 jobs/s | 49 987–49 993 |
| p50 / p99 | 178–202 µs / 3.5–3.6 ms | 148–173 µs / 3.58 ms |
| CPU/job | 25.3–28 µs | 22.4–24.1 µs |

Caveats: no interleaved A/B (the old binary was not kept): CPU/job is compared with earlier campaigns, which vary by ±15 %; the measured saving (≈ 21.5 MB) exceeds the 15 MB projection, with no verified explanation; the number of entries in `wide` on this bench was not recorded (expected: 0). Against Redis with a 60 s trace (450 MB): ≈ −70 %, the same non-equivalent comparison as before.

### 5.8 Dense `done` table (feature `dense-done`)

Open-addressing table (`done_table.rs`): linear probing, backward-shift deletion (no tombstones), 3/4 fill cap, ×1.25 growth (60–75 % fill against ≈ 54 % on average for hashbrown), modulo-free range reduction. The null key marks a free slot; id 0 is stored separately. It is no longer the default since `split-done` (below); `--no-default-features` gives the standard `HashMap`. There is no start-up switch.

Tests: comparison with `HashMap` under 200 000 inserts/removals over 3 000 keys (clusters, wrap-around), id 0 and shrinking; the 16 suites pass with the feature in the three modes.

Interleaved A/B, 4 passes, Zero-Dispatch, 4 shards, 50 k jobs/s, 1 M jobs, 60 s retention (feature `slot64`: key aligned to 16 → 64 B slot, to isolate the slot effect):

| Variant | RSS | CPU/job | p50 | p99 |
|---|---|---|---|---|
| hashbrown, 64 B | 157.1–157.6 MB | 22–27 µs | 149–210 µs | 3.53–3.62 ms |
| hashbrown, 56 B | 135.9–136.2 MB | 22–26 µs | 148–203 µs | 3.53–3.59 ms |
| dense, 64 B | 120.3–120.7 MB | 22–28 µs | 158–211 µs | 3.52–3.61 ms |
| dense, 56 B | 103.1–106.0 MB | 22–27 µs | 156–212 µs | 3.53–3.62 ms |

Throughput held (49 971–49 990 jobs/s) everywhere. No CPU or latency difference beyond noise (±15 %); the 56 B slot is therefore measured with no CPU cost against 64 B. Dense gain: ≈ −24 % RSS (136 → 103–106 MB). Against Redis with a 60 s trace (450 MB): ≈ −77 %.

Caveats: RSS read at end of run, so dependent on table fill at that instant (the rehash peak and position relative to the growth threshold vary with job count); rehash latency spikes (×1.25 table, more frequent than ×2) are only visible at p99.9 and were not measured; slice-based retention was not compared in A/B (old version not kept).

Validation before making it the default:

- Operation latencies (manual test `cargo test --release -p solid-engine-core latency -- --ignored --nocapture`, 2 M inserts with a 250 000-entry sliding window): insert p99.9 4.5 µs (hashbrown) vs 0.29 µs (dense); p99.99 10 vs 7.9 µs; maximum pause 13.3 ms vs 3.3 ms.
- End to end, 4 interleaved passes hashbrown 56 / dense 56: RSS 135.8–136.2 vs 103.2–105.7 MB; p99.9 4.6–4.7 vs 4.6–4.8 ms; throughput held; CPU/job 20–22 vs 19–23 µs (indistinguishable).
- Dense rehash (`mem_report`, per shard, 1 M jobs): 34 to 40 rehashes, maximum pause 1.2 to 10.9 ms, total 8 to 37 ms over ≈ 20 s; maximum probe length 124–171.
- Tests: comparison with `HashMap` under churn, probing invariant close to 75 % after clustered deletions, id 0; 16 suites green in the three modes.

Caveats: a rehash pause of up to ≈ 11 ms blocks the shard concerned (hashbrown has pauses of the same order, 13 ms measured in the unit test, but not instrumented end to end); it does not appear at this bench's p99.9; the maximum probe of 171 is an isolated spike (insert p99.99 7.9 µs) but shows that 75 % fill creates long clusters; no multi-hour churn test.

Prolonged churn (dense, direct, 4 shards, 50 k jobs/s, 60 s retention, 20 M jobs ≈ 6.7 min, ≈ 750 000 retained jobs per shard in steady state): throughput 49 990 jobs/s; p50 182 µs, p99 3.58 ms, p99.9 4.6 ms; CPU/job ≈ 25 µs. RSS: 109 MB at 20 s, 325 MB at ≈ 60 s, then plateau at 326–331 MB (+6 MB over 5 min, `malloc_free_held` rising from 4 to 9 MB); no rehash after stabilisation (44 → 45, no capacity oscillation: 870 133 for 750 000 entries). Maximum rehash pause: 31–35 ms when crossing ≈ 700 k entries per shard (against 1–3 ms at 250 k): it grows roughly linearly with size. Maximum probe length: 132 → 163–234 over 5 min.

Limits: only ≈ 7 min, not 2 h; no per-30 s-window latencies (the bench only aggregates at end of run); no variable-load profile; hashbrown rehash pause at this size not measured. A ≈ 35 ms pause suspends a shard (≈ 400 requests waiting at 12.5 k jobs/s): invisible at p99.9, probably visible at p99.99. If that matters, options were: incremental rehash, or lowering the cap to 70 %.

#### 5.8.1 `split-done` variant (default)

The table is split into 64 independent sub-tables (partition by hash, position by rotated hash): a rehash only moves one sub-table. No progressive migration, no double lookup. Compile-time fallback: `--no-default-features --features dense-done` (non-partitioned dense table) or `--no-default-features` (`HashMap`).

| | dense | split-64 |
|---|---|---|
| Max rehash pause, 1 M jobs (3 passes) | 2.8–8.2 ms | 0.22–0.76 ms |
| Max rehash pause, 20 M churn (≈ 750 000 entries/shard) | 31–35 ms | 0.6–0.75 ms |
| Rehashes per shard (1 M / 20 M) | 40 / 45 | 1 344 / 1 664 |
| Cumulative rehash time per shard, 20 M | ≈ 35 ms (1 M: 8–37 ms) | ≈ 110 ms |
| RSS, 1 M jobs | 103–105 MB | 114–116 MB (+10 %) |
| RSS, 20 M churn, plateau | 326–331 MB | 298–314 MB |
| CPU/job, 1 M | 18.6–21.4 µs | 20.9–21.2 µs |
| p99.9, 1 M | 4.8–5.0 ms | 4.55–4.78 ms |
| p50 / p99 / p99.9, 20 M churn | 182 µs / 3.58 ms / 4.6 ms | 162 µs / 3.59 ms / 4.62 ms |

The 10 % memory overhead at 1 M jobs is not found at 750 000 entries per shard (hypothesis: rounding of sub-table sizes with ×1.25 growth, not verified by a separate measurement). Total rehash work is ≈ 3× higher but spread over 1 600 small pauses. Unit-level insert p99.99 degrades (7.9 → 38.8 µs: the 1 346 small rehashes account for more than 0.01 % of inserts). Maximum probe length: 160–203, as with dense. Tests: sub-table balance for sequential or constant-bit ids (max deviation ≤ 10 %), comparison with `HashMap`, 16 suites green in the three modes with the feature.

Default binary check (4 interleaved passes, 1 M jobs, non-partitioned dense / split-64): throughput 49 980–49 989 jobs/s; p50 147–199 / 156–194 µs; p99.9 4.62–4.65 / 4.54–4.58 ms; RSS 103–105 / 113–115 MB; CPU/job 23–27 / 23–26 µs. A p50 of 290 µs and a p99.9 of 5.05 ms seen on one isolated run were not reproduced (noise).

Shrinking: `shrink_to` only shrinks one sub-table per `tick` (to bound the pause); since the shard has no deadline after the last purge, `next_deadline` returns `last tick + 1 ms` while a shrink is pending, otherwise the remaining sub-tables would have stayed large until the next activity (a defect found while preparing the default activation). Test `done_table_shrinks_completely_after_large_purge`: 100 000 jobs purged, final capacity ≤ 4 096. A shrink's duration is not measured separately (it is a one-sub-table rehash, of the order of the measured rehash pauses); RSS returned to the OS after purge not measured at that point; a single 20 M run per variant; no per-window latencies or end-to-end p99.99.

### 5.9 Memory after purge (split-done)

`BENCH_PURGE_CYCLES=3 BENCH_PURGE_WAIT=75`: 1 M jobs at 50 k/s, then 75 s with no command (60 s retention), three times in the same server (direct, 4 shards). Start: RSS 35 MB.

| Cycle | RSS after fill | RSS after 75 s without commands | Allocated memory (`malloc_in_use`) after purge | Free retained by glibc |
|---|---|---|---|---|
| 1 | 115.7 MB | 37.8 MB | 2 MB | 33 MB |
| 2 | 123.8 MB | 62.1 MB | 2 MB | 57 MB |
| 3 | 126.1 MB | 59.8 MB | n.r. | n.r. |

- The `done` table returns to 0 entries and to its minimum capacity (3 072 slots per shard, 229 KB) with no activity, in every cycle: the `next_deadline` fix works end to end.
- Allocated memory is identical from one cycle to the next (≈ 96 MB at end of fill, 31 + 65 MB mmapped in cycle 1, 96 MB in the arena in cycle 2): no accumulation on the engine side.
- RSS does drift: +8 MB (cycle 2) then +2.3 MB (cycle 3) at end of fill; 38 → 62 → 60 MB at idle. Cause visible in `mallinfo2`: in cycle 2 glibc raised its mmap threshold, tables go into the arena and 25 then 57 MB stay free there but are not returned to the OS. This is allocator behaviour, not the engine; only 3 cycles, stabilisation not demonstrated.
- Sub-table shrinking: 2 600 to 5 300 shrinks per shard per cycle (shrinking proceeds in steps during expiry); maximum shrink pause 0.3–2.6 ms.
- Ideas at that point (not implemented): `malloc_trim(0)` at the end of a shrink, or fixing the mmap threshold.
- Not verified: server shutdown during a pending shrink (see below).

**`malloc_trim(0)` fix.** When the `done` shrink finishes (`take_shrink_finished`), the shard calls `malloc_trim(0)` (glibc only). Measurement, 4 cycles in the same process (1 M jobs, 75 s without commands):

| Cycle | RSS after fill | RSS after purge |
|---|---|---|
| 1 | 113.8 MB | 5.6 MB |
| 2 | 126.2 MB | 5.7 MB |
| 3 | 126.2 MB | 17.2 MB |
| 4 | 129.2 MB | 7.2 MB |

Idle RSS no longer drifts (5–17 MB, against 38–62 MB without trim). One `malloc_trim` per shrink completion, off the hot path. Caveat: 4 cycles, Docker Desktop.

**Coordinated trim.** Shards no longer make the call themselves. `trim_memory()` raises a flag and wakes a dedicated `trim` thread (outside the shards) that runs at most one `malloc_trim(0)` per second, merging requests. Counters `trims` and `trim_max_us` in `mem_process`. Measurement (3 cycles, 4 shards): RSS after purge 5.7 / 6.3 / 5.8 MB, 12 trims, maximum trim duration 7.1 ms (outside the shards). `malloc_free_held` stays high (≈ 45 MB): these are pages returned to the OS by `madvise`, absent from RSS. RSS is read with the same method (`/proc/self/statm`) on the same server process.

**Shutdown during a shrink.** `crates/solid-engine-server/tests/shutdown.rs` fills 30 000 jobs (300 ms retention), requests a trim, then stops the server 0, 2, 10, 50 and 200 ms after retention ends. Shutdown in 6–15 ms every time, with no blocking (5 s bound). Limit: the test does not explicitly wait for a shrink to be in progress; the chosen delays cover the shrink window without proving it.

**Windows.** `BENCH_WINDOW_SECS=N` prints, per window of N seconds: sample count (n), throughput, p50, p99, p99.9, p99.99, max, requests > 5 / 10 / 20 ms, CPU/job, current and maximum RSS, rehashes, shrinks and trims (count and maximum duration). Percentiles are computed on each window's samples (no averaging of percentiles). Each sample carries a monotonic timestamp (high 32 bits, in ms), so windows follow real time even if the generator falls behind. Server events (rehash, shrink, trim) come from `SOLID_ENGINE_MEM_STATS_MS` (250 ms under `BENCH_WINDOW_SECS`, 5000 ms by default) and are read from `server.err`, so they are dated to within that interval. Print n: a p99.99 over a 5 s window rests on very few samples and remains sensitive to a few rare events.

**Variable load.** `BENCH_RATE_PROFILE="rate_per_worker:seconds,..."` (for example `15000:30,30000:30,0:60`) chains rate steps; `0` suspends emission. `BENCH_TAIL_SECS=N` observes the server N seconds after the last load (expiries, shrinks, trims, RSS returned). The cost of the instrumentation was measured over 3 interleaved passes: CPU/job 27 / 25.6 / 23.4 µs without, 28 / 25.3 / 26.7 µs with, i.e. within noise (±15 %). A short trial (10 k → 50 k → 0 jobs/s, 5 s windows) validated operation. **The 20-minute campaign was not completed** (stopped): there is no result to cite on the correlation between p99.99, rehashes, trims and load changes. 5 s windows observed before the full instrumentation: p99.99 5.6–19.5 ms, max up to 19.5 ms (gaps that global p99.9 values hide).

## 6. General caveats

- Campaigns differ in host, mode, job count, retention and binary; do not merge rows across tables.
- Most measurements ran on Linux in Docker Desktop VMs, not on native Linux.
- RSS is approximate: usually read once at the end of a run, and it depends on allocator behaviour (glibc retention, mmap threshold) as much as on live data.
- SolidEngine features (retention, deduplication, `GetJob`, fencing) are not strictly equivalent to the Redis Lua scripts of the harness, even in the "60 s trace" variant.
- Many comparisons are not interleaved A/B; the CPU/job noise is ±15 %.
