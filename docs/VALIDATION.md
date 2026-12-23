# Validation and known reserves

This page lists what has been qualified, how to re-run it, and what is **not** established. "Qualified with reserves" must not be read as "production-qualified".

## Automated checks (CI)

GitHub Actions runs on every push and pull request (Rust 1.97.1):

| Job | Content |
|---|---|
| standard | `cargo test --release --workspace` with default features, root package `solid-engine-tests` (`tests/persistent_formats.rs`) included |
| wal-diagnostics | storage and server tests with `wal-diagnostics` |
| snapshot-fault-injection | server: `snapshot_worker_faults` with `snapshot-fault-injection`; `snapshot_faults`, `snapshot_gate`, `snapshot_single_flight` and `durability` with `snapshot-fault-injection,wal-fault-injection`; storage tests with `snapshot-fault-injection` |
| combined features | storage and server tests with `snapshot-fault-injection,wal-diagnostics`; `kill_audit_load` is only compiled |
| clippy | `rustfmt --check` (workspace and fuzz targets), `cargo check` with `-D warnings`, `clippy` with `-D clippy::allow_attributes -D clippy::allow_attributes_without_reason`, standard and combined features, validation features of the `solid-wal`, `solid-snapshot`, `solid-spsc` and `solid-mpsc` libraries; compilation of the fuzz targets |
| features | `scripts/check_each_feature.sh`: every package checked (`--all-targets`, `-D warnings`) with its default features, without them, and with each of its features enabled alone (validation features and `mut_*` mutants included) |

Tests marked `#[ignore]` (benches, campaigns, tests that need a Linux tmpfs or a long budget) are never run by CI.

Code-quality policy: warnings are fixed at their cause, never silenced with `#[allow(...)]` (see `.github/copilot-instructions.md`).

### Test targets not run by CI

61 test targets declare `required-features`; the jobs above run 25 of them. The other 36 only run by hand, for example `cargo test --release -p solid-engine-server --features wal-fault-injection --test durable_ack`:

| Required features | Targets |
|---|---|
| `wal-fault-injection` | server: `c22_ad4`, `c24c3_ad4_exact`, `c25b_f6_f7_witnesses`, `c2_b2_snapshot_failstop`, `c2_t13_writer_semantics`, `c2_t20b1_wal_observer`, `c2_t20b3_full_reconciliation`, `c2_t20c1_push_capacity`, `c2_t20c1p_wal_rotations`, `c2_t7_enospc`, `durable_ack`, `fault`, `fault_backpressure`, `g3c_w6_ad4`; storage: `fault_model`, `fault_model2` |
| `snapshot-fault-injection`, `wal-fault-injection` | `levelc_smoke` |
| `levelc-fault`, alone or with `snapshot-fault-injection` and/or `wal-fault-injection` | `c25d_f9_subscription_panic`, `levelc_c1b`, `levelc_c22`, `levelc_c23`, `levelc_c23b`, `levelc_c23c`, `levelc_c23d`, `levelc_c23e`, `levelc_c23f`, `levelc_c25`, `levelc_c2_perf` |
| `spsc-test-hooks`, alone or with other features | `g3b2_r1_late_snapshot`, `g3b2_r1_tcp_spsc`, `g3b2_r1_tcp_spsc_safety`, `g3b2_spsc`, `g3c_t4_shutdown_trace`, `g3c_w5_writer_death`, `g3c_w8_concurrent_composition` |
| `test-state-hooks` | `c23_repro` |

Their last run is reported in [Crate-split qualification](#crate-split-qualification). A CI job for the `wal-fault-injection` targets would close the largest part of this gap.

## Qualification campaigns

| Campaign | Content | Result |
|---|---|---|
| E4 | 120 paired SIGKILL: strict and balanced, three scenarios around snapshot publication, worker OFF/ON | no invariant violation observed; re-run with 5 seeds: 60/60 (see [Crate-split qualification](#crate-split-qualification)) |
| E5 | deterministic aborts at the snapshot publication boundaries | 140 injections in an earlier, untracked version of the bench: no violation observed. The tracked `e5_matrix` could no longer complete after WAL-02 (`642a18d`); fixed in `b2da822`: 100/100 |
| Non-regression 78c60f6 | 12 SIGKILL (16-byte payload), Linux/Docker | 12/12 |
| Large payloads | 24 SIGKILL, 32 and 64 KB payloads, ceiling lowered to 1 MiB | 24/24; `bad_crc=0`, no lost ACK in `strict`; ceiling reached in the 4 runs whose log could be read |
| Fault campaigns C2-F (B1, B2) | ENOSPC and I/O error injection | see [DURABILITY.md](DURABILITY.md) |
| P2 to G3 qualification | AD-4 claim durability, Q-C10 tail refusal, SPSC, channels | qualified with reserves, see below |

Command worth keeping (CI runs the equivalent):

```
cargo test --release -p solid-engine-server \
  --features snapshot-fault-injection \
  --test snapshot_worker_faults
```

The SIGKILL campaigns are `#[ignore]` tests of `solid-engine-server`:

```
cargo test --release -p solid-engine-server --test e4_sigkill -- --ignored
cargo test --release -p solid-engine-server --features snapshot-fault-injection \
  --test e5_inject -- --ignored
```

## Concurrency verification

- **Loom model tests** exist for the SPSC lane (`crates/solid-spsc/tests/loom_spsc.rs`, `sync` shim) and for the directory-sync proof protocol (`crates/solid-wal/tests/loom_dirsync.rs`). They validate the synchronisation properties of those models only, not file-system durability. They run with `RUSTFLAGS="--cfg loom"` and are **not part of the CI**.
- No ThreadSanitizer run and no memory-leak test have been performed.
- Unit tests of `solid-spsc` cover FIFO order, full lane, wraparound, seal, `drain_until`, single destruction of pending values and the slot guard on panic.
- Multiplexing tests (`crates/solid-engine-server/tests/pipelining.rs`, 3 modes): out-of-order responses over 256 in-flight requests, and 24 brutal disconnections with a limit of 4 connections.
- Durable-ACK boundary (`crates/solid-engine-server/tests/durable_ack.rs`, feature `wal-fault-injection`, not run by CI): in `strict`, no success while the `fsync` of the concerned shard is held; a failed `fsync` confirms nothing and leaves the shard failed; one shard's `fsync` never releases another shard's responses; in `balanced` the response precedes the `fsync` **except for claims** (AD-4). There is no explicit `durable_seq` counter: the guarantee is structural (responses travel in the `Commit`).

No deadlock has been observed, which is not a proof of absence of deadlocks.

## Persistent formats and parsers

- **Format tests** (`tests/persistent_formats.rs`, package `solid-engine-tests`): a WAL segment written by `solid-wal` with records encoded by `solid-engine-core`, and a snapshot published by `solid-snapshot`, are compared byte for byte with their documented layout, then recovered by `solid-engine-storage`. They run with `cargo test --workspace`.
- **Fuzz targets** (`fuzz/`, cargo-fuzz layout, standalone workspace): `wal_segment` (segment framing, checksums, record decoding), `snapshot_file` (snapshot container, shard state decoding) and `protocol_frame` (framing, request and response decoding). Every input must be decoded or rejected with an error, never cause a panic. Run with `cargo +nightly fuzz run <target>` (requires `cargo-fuzz`); CI only compiles them. An initial run of 120 s per target (coverage instrumentation, without AddressSanitizer) found no crash; this is not a fuzzing campaign.

## Crate-split qualification

The split into `solid-wal`, `solid-snapshot`, `solid-spsc` and `solid-mpsc` (`4f4a151`) and the fixes that followed it (up to `b2da822`) were compared with the tree before the split (`58bcebe`), with the same harnesses. Runs alternated between the two trees on the same machine (macOS, Apple Silicon, 12 cores, shared and loaded, Rust 1.97.1); Linux runs used Docker Desktop (`rust:1-bookworm`, Rust 1.99.1, tmpfs volumes).

### Persistent formats and crash recovery

- `c24c2_exact_wal::d89_generate_data_dir` writes byte-identical WAL and snapshot data directories on both trees; `tests/persistent_formats.rs` pins both layouts in CI.
- Crash campaigns. Invariants checked on every run: in `strict` no acknowledged job lost; in `balanced` only records absent from disk lost; no bad CRC, no duplicate, no sequence gap, I1 to I4 respected.

| Campaign | 58bcebe | current tree |
|---|---|---|
| E4 `e4_matrix`: strict and balanced, 3 scenarios, worker OFF/ON, 5 seeds | 60/60 | 60/60 |
| E5 `e5_matrix`, harness of `b2da822` on both trees: worker ON boundaries 1, 2, 3, 4, 5, 6, 9 and worker OFF boundaries 2, 9, 10, strict and balanced, 5 repetitions | 100/100 | 100/100 |
| `kill_audit` | pass; another run failed because its check outlasted the 60 s completed retention (harness fixed in `bc040dc`) | pass |

- Cross-version recovery (data written by one tree, recovered by the other): E4 60/60 and E5 boundaries 4 and 9 20/20 in each direction; `kill_audit` written by `58bcebe` and recovered by the current tree, and the reverse: no loss.
- B1, real ENOSPC on a 2 MiB tmpfs (Linux), with an adapted copy of `c2_b1_partial_wal` (data root on the tmpfs, see the reserves): a partial tail was produced in 12/12 scenarios; the restart refused it as `storage corruption` and left the WAL byte for byte intact in 12/12; after truncation to the valid prefix (operator action), no confirmed job lost, contiguous sequences, two restarts identical. Same result on both trees.

### Ignored tests

`58bcebe` has 25 `#[ignore]` tests; the current tree has 24 with default features, since `e5_inject` now requires `snapshot-fault-injection`. Results are the same on both trees:

| Tests | Result |
|---|---|
| `c23b_perf_light`, `c2_t8_batch_bytes`, `c2_t9_autonomous_writes` (2), `c2_t10_future_cost` (2), `c2_t12a_recovery_cost`, `c2_t12b_partial_recovery_append`, `c2_t12c_lease_obligations`, `c2_wal_cost`, `e2_bench`, `e9_endurance`, `e11_shards` (9 configurations), `mem_profile`, `slow_client::stall_probe`, core `done_table` latency report | pass |
| `e4_sigkill`, `e5_inject`, `kill_audit` | pass (above) |
| `c24c2_exact_wal::d89_generate_data_dir` | byte-identical outputs |
| server library: `c25_f1_wait_survives_connection_handler`, `d416_lost_response_after_admission_effect_exists_and_non_admission_effect_absent`, `hg1_dispatch_stream_never_reserves_after_stop` | pass with `scripts/run_isolated_lib_tests.sh` (6/6 with `snapshot-fault-injection`) |
| `durability_probe::balanced_loss_probe` | 4/5 runs on each tree (see the reserves) |
| `c2_b1_partial_wal` | fails on both trees (see the reserves) |

### Feature-gated targets outside CI

macOS, current tree. `g3b2_r1_tcp_spsc`, `g3b2_r1_tcp_spsc_safety`, `g3c_t4_shutdown_trace`, `g3c_w8_concurrent_composition`, `levelc_c23f` and `c25d_f9_subscription_panic` only contain tests on Linux. The `wal-fault-injection` and `test-state-hooks` groups were built with `snapshot-fault-injection` too, the only way to build them on `58bcebe`:

| Targets | Passed / failed / ignored |
|---|---|
| the 14 `wal-fault-injection` server targets, `levelc_smoke` | 45 / 0 / 16 (the ignored ones need a Linux tmpfs) |
| `levelc_c1b`, `levelc_c22` | 10 / 0 / 2 |
| `levelc_c23`, `levelc_c23b` | 6 / 0 / 0 |
| `levelc_c23c`, `levelc_c23d`, `levelc_c23e`, `levelc_c25` | 24 / 3 / 0 (`58bcebe`: 23 / 4) |
| `levelc_c2_perf` | 0 / 0 / 1 |
| `g3b2_spsc` | 11 / 1 / 0 (same on `58bcebe`) |
| `g3b2_r1_late_snapshot` | 1 / 0 / 0 |
| `g3c_w5_writer_death` | 0 / 1 / 0 (same on `58bcebe`) |
| `c23_repro` | 20 / 0 / 1 |
| storage `fault_model`, `fault_model2` | 3 / 0 / 0 |

Linux (Docker), current tree, each feature set exactly as required by the targets:

| Targets | Passed / failed |
|---|---|
| `g3b2_spsc` | 12 / 0, direct-mode test included |
| `g3b2_r1_late_snapshot`, `g3b2_r1_tcp_spsc`, `g3c_w8_concurrent_composition` | 9 / 0 |
| `g3b2_r1_tcp_spsc_safety`, `g3c_t4_shutdown_trace` | 6 / 0; T4 used its whole 1 200 s budget without a violation |
| `g3c_w5_writer_death` | 1 / 0 |
| `c23_repro` (`test-state-hooks` alone) | 19 / 0 |
| `c23_repro::w_c5_unavailable_shard` (also needs `snapshot-fault-injection`; ignored by default, run in direct reactor mode `SOLID_ENGINE_REACTORS=1 SOLID_ENGINE_REACTOR_DIRECT=1`) | 1 / 0, same on `58bcebe` |
| `levelc_c23f`, `c25d_f9_subscription_panic` | 19 / 0 in each of 3 runs; `58bcebe`: 19 / 0 twice, and once 17 / 2 with another container running (`w3_concurrent_producers_during_close`, then `w4` after it, see the reserves) |
| storage `fault_model`, `fault_model2` (`wal-fault-injection` alone) | 3 / 0 |
| the 14 `wal-fault-injection` server targets, ignored tests included | 44 / 12; `58bcebe` (built with `snapshot-fault-injection` too, which enables 3 more tests): 47 / 12, the same 12 failures with the same causes |

Every failure above also occurs on `58bcebe` and is listed in the reserves.

### Performance

Same machine, alternated runs (medians); the machine was shared and loaded, so differences of a few percent are within run-to-run variance.

| Measure | 58bcebe | current tree |
|---|---|---|
| `c23b_perf_light` in-process push throughput, 22 alternated pairs | 379 232 ops/s | 369 687 ops/s; median of the pair ratios 0.981 (0.54 to 1.18) |
| `c23b_perf_light` latency p50 / p99 | 19 750 / 38 896 ns | 19 750 / 39 438 ns |
| `e2_bench` push/s; latency p50 / p99 / p99.9 | 107 240; 31 / 98.5 / 183 µs | 113 193; 30 / 91 / 165 µs |
| `e2_bench` RSS | 319 MB | 320 MB |
| `mem_profile` jobs acknowledged in 20 s (range 6.6 M to 10 M); p99 / p99.9 | 9.20 M; 16.45 / 147 ms | 8.66 M; 16.61 / 137 ms |
| done table p99 insert / remove | 188 / 334 ns | 166 / 292 ns |
| `c2_t12a_recovery_cost` restart S2 / S3 | 48.6 / 75.1 ms | 51.0 / 68.7 ms |
| write path, 10^6 pushes: instructions / cycles | 8 654 M / 5 488 M | 8 422 M / 4 961 M |
| recovery, 10^6 jobs on 2 shards, WAL only | 230.0 ms | 241.0 ms (+4.8 %) |
| recovery, 10^6 jobs on 2 shards, snapshot every 2·10^5 records | 258.1 ms | 244.6 ms (−5.2 %) |

WAL-only recovery runs 2.1 % more instructions (3 277 M against 3 209 M) and 5.2 % more cycles (1 393.6 M against 1 325 M): `solid_wal::reader::Frames::next` is no longer inlined across the crate boundary, and the rest is a code-layout effect. Forcing that inlining brought the instructions back to 3 203.8 M but raised the cycles to 1 483.2 M (+12 % over the tree before the split), so it was not kept; LTO or `codegen-units = 1` in the release profile remain to be evaluated.

## Known reserves

- SIGKILL is not a power cut; no power-loss test.
- Linux campaigns ran on Docker Desktop (overlayfs, tmpfs for the ENOSPC tests), not on native Linux hardware. Linux-only tests cannot run on the macOS development machine. Those of `c24b_capabilities_reactor`, `g3b2_r1_spawn_failure`, `g3b2_r1_wi_p12_engine` (default features), `c22_fanout_fail`, `c2_t20c1c_v3b_wake`, `c2_t20c1c_v3c1_finalize` and `r1a_reactor` (`snapshot-fault-injection`) run in CI; those of `g3b2_r1_tcp_spsc`, `g3b2_r1_tcp_spsc_safety`, `g3c_t4_shutdown_trace`, `g3c_w8_concurrent_composition`, `levelc_c23f` and `c25d_f9_subscription_panic` only run by hand.
- 36 test targets that need test features are not run by CI (see [Test targets not run by CI](#test-targets-not-run-by-ci)); neither are the `#[ignore]` tests.
- Stale ENOSPC harnesses. These `#[ignore]` tests fail identically on `58bcebe` and on the current tree; they predate rules they now contradict:
  - `c2_b1_partial_wal` links its shard directory to a small tmpfs, which the locked-root check refuses (a shard directory must be the data root or a direct child of it, symbolic links resolved), and it expects recovery to truncate the partial tail, which Q-C10 refuses. The adapted copy run above (B1) reproduces its scenario under the current contract.
  - `c2_t20c1_push_capacity::c1_11_enospc_partial_write_with_controller` passes every check before its restart, then expects the partial tail to be truncated; the restart is refused (Q-C10).
  - In `c2_t7_enospc`, 10 tests put shard directories behind symbolic links and are refused by the locked-root check. `c2_f8_failstop` passes parts A and B; part C restarts with 0 bytes free and fails, either with ENOSPC (the incarnation is written durably before any recovery write, AD-5) or with the Q-C10 refusal of a partial tail, depending on which write found the disk full first. Built with the same features (`wal-fault-injection,snapshot-fault-injection`), both trees show both outcomes: `58bcebe` 8 ENOSPC and 5 refusals in 13 runs, current tree 9 and 3 in 12 runs (with `wal-fault-injection` alone: 13 ENOSPC in 13 runs). Run in one process, a failing test leaves its ballast file and makes the following tests fail.
- Stale or load-dependent witnesses, same behavior on both trees:
  - the three `levelc_c23d::wd02_*` witnesses characterize WD-02 before its fix (`c2785ae`) and fail since, as their header announces; `levelc_c23e` holds the post-fix witnesses. `levelc_c23d::bound_reduced_capacity_harness` failed once on `58bcebe` ("ronde trop longue"), under load.
  - `levelc_c23f::w3_concurrent_producers_during_close` arms the reactor panic 2 ms after starting its producers; if they finish first, the reactor never panics, the test times out and the armed injection makes `w4` fail too (seen once in 6 runs, on `58bcebe`, with another container running).
  - `g3b2_spsc::t12_direct_mode_excluded_and_capacity_refused_before_admission` and `g3c_w5_writer_death::g3c_w5_writer_death_and_late_response` fail on macOS and pass on Linux; they are not restricted to Linux.
  - `durability_probe::balanced_loss_probe` bounds the `balanced` loss at 5 %: one run in five exceeded it on each tree (10.67 % and 8.56 %), the lost records being almost all absent from disk; the bound is load-sensitive.
- Several campaigns use a single seed or a small number of runs; run-to-run variance in benchmarks is 10 % or more.
- The multi-shard claim scan is not atomic: under heavy contention a claim can return "empty" while a job has just been pushed (the client retries).
- A claim with `wait_ms > 0` on an empty channel creates a thread; a bounded wait scheduler would be preferable under high concurrency.
- At 512 workers the bench suffers `Connection reset` whose cause is not identified.
- Shard counts up to 32 were tested; the configuration limit is 65 535 shards and has not been exercised.
- `SOLID_ENGINE_SNAPSHOT_WORKER` is experimental and must not be enabled in production.
