# Validation history

Earlier qualification campaigns, kept as they were written. **They describe the revision they name, not the current one**: the current
checks, their results and the open reserves are in [VALIDATION.md](VALIDATION.md).

## Campaigns before the crate split

| Campaign | Content | Result |
|---|---|---|
| E4 | 120 paired SIGKILL: strict and balanced, three scenarios around snapshot publication, worker OFF/ON | no invariant violation observed; re-run with 5 seeds: 60/60 (see [Crate-split qualification](#crate-split-qualification)) |
| E5 | deterministic aborts at the snapshot publication boundaries | 140 injections in an earlier, untracked version of the bench: no violation observed. The tracked `e5_matrix` could no longer complete after WAL-02 (`642a18d`); fixed in `b2da822`: 100/100 |
| Non-regression 78c60f6 | 12 SIGKILL (16-byte payload), Linux/Docker | 12/12 |
| Large payloads | 24 SIGKILL, 32 and 64 KB payloads, ceiling lowered to 1 MiB | 24/24; `bad_crc=0`, no lost ACK in `strict`; ceiling reached in the 4 runs whose log could be read |
| Fault campaigns C2-F (B1, B2) | ENOSPC and I/O error injection | see [DURABILITY.md](DURABILITY.md) |
| P2 to G3 qualification | AD-4 claim durability, Q-C10 tail refusal, SPSC, channels | qualified with reserves |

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
- B1, real ENOSPC on a 2 MiB tmpfs (Linux), with an adapted copy of `c2_b1_partial_wal` (data root on the tmpfs, see the last section): a partial tail was produced in 12/12 scenarios; the restart refused it as `storage corruption` and left the WAL byte for byte intact in 12/12; after truncation to the valid prefix (operator action), no confirmed job lost, contiguous sequences, two restarts identical. Same result on both trees.

### Ignored tests

`58bcebe` has 25 `#[ignore]` tests; the current tree has 24 with default features, since `e5_inject` now requires `snapshot-fault-injection`. Results are the same on both trees:

| Tests | Result |
|---|---|
| `c23b_perf_light`, `c2_t8_batch_bytes`, `c2_t9_autonomous_writes` (2), `c2_t10_future_cost` (2), `c2_t12a_recovery_cost`, `c2_t12b_partial_recovery_append`, `c2_t12c_lease_obligations`, `c2_wal_cost`, `e2_bench`, `e9_endurance`, `e11_shards` (9 configurations), `mem_profile`, `slow_client::stall_probe`, core `done_table` latency report | pass |
| `e4_sigkill`, `e5_inject`, `kill_audit` | pass (above) |
| `c24c2_exact_wal::d89_generate_data_dir` | byte-identical outputs |
| server library: `c25_f1_wait_survives_connection_handler`, `d416_lost_response_after_admission_effect_exists_and_non_admission_effect_absent`, `hg1_dispatch_stream_never_reserves_after_stop` | pass with `scripts/run_isolated_lib_tests.sh` (6/6 with `snapshot-fault-injection`) |
| `durability_probe::balanced_loss_probe` | 4/5 runs on each tree (see the last section) |
| `c2_b1_partial_wal` | fails on both trees (see the last section) |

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
| `levelc_c23f`, `c25d_f9_subscription_panic` | 19 / 0 in each of 3 runs; `58bcebe`: 19 / 0 twice, and once 17 / 2 with another container running (`w3_concurrent_producers_during_close`, then `w4` after it, see the last section) |
| storage `fault_model`, `fault_model2` (`wal-fault-injection` alone) | 3 / 0 |
| the 14 `wal-fault-injection` server targets, ignored tests included | 44 / 12; `58bcebe` (built with `snapshot-fault-injection` too, which enables 3 more tests): 47 / 12, the same 12 failures with the same causes |

Every failure above also occurs on `58bcebe` and is explained in the last section.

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

## Tests that failed at `b2da822`

All of them were corrected afterwards: the full-disk tests follow the present contract (`qualification/long_tests.py full-disk` runs
them), and the others no longer depend on the speed of the machine. Text of the time:

- Stale ENOSPC harnesses. These `#[ignore]` tests fail identically on `58bcebe` and on the current tree; they predate rules they now contradict:
  - `c2_b1_partial_wal` links its shard directory to a small tmpfs, which the locked-root check refuses (a shard directory must be the data root or a direct child of it, symbolic links resolved), and it expects recovery to truncate the partial tail, which Q-C10 refuses. The adapted copy run above (B1) reproduces its scenario under the current contract.
  - `c2_t20c1_push_capacity::c1_11_enospc_partial_write_with_controller` passes every check before its restart, then expects the partial tail to be truncated; the restart is refused (Q-C10).
  - In `c2_t7_enospc`, 10 tests put shard directories behind symbolic links and are refused by the locked-root check. `c2_f8_failstop` passes parts A and B; part C restarts with 0 bytes free and fails, either with ENOSPC (the incarnation is written durably before any recovery write, AD-5) or with the Q-C10 refusal of a partial tail, depending on which write found the disk full first. Built with the same features (`wal-fault-injection,snapshot-fault-injection`), both trees show both outcomes: `58bcebe` 8 ENOSPC and 5 refusals in 13 runs, current tree 9 and 3 in 12 runs (with `wal-fault-injection` alone: 13 ENOSPC in 13 runs). Run in one process, a failing test leaves its ballast file and makes the following tests fail.
- Stale or load-dependent witnesses, same behavior on both trees:
  - the three `levelc_c23d::wd02_*` witnesses characterize WD-02 before its fix (`c2785ae`) and fail since, as their header announces; `levelc_c23e` holds the post-fix witnesses. `levelc_c23d::bound_reduced_capacity_harness` failed once on `58bcebe` ("ronde trop longue"), under load.
  - `levelc_c23f::w3_concurrent_producers_during_close` arms the reactor panic 2 ms after starting its producers; if they finish first, the reactor never panics, the test times out and the armed injection makes `w4` fail too (seen once in 6 runs, on `58bcebe`, with another container running).
  - `g3b2_spsc::t12_direct_mode_excluded_and_capacity_refused_before_admission` and `g3c_w5_writer_death::g3c_w5_writer_death_and_late_response` fail on macOS and pass on Linux; they are not restricted to Linux.
  - `durability_probe::balanced_loss_probe` bounds the `balanced` loss at 5 %: one run in five exceeded it on each tree (10.67 % and 8.56 %), the lost records being almost all absent from disk; the bound is load-sensitive.
