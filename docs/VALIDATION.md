# Validation and known reserves

This page lists what has been qualified, how to re-run it, and what is **not** established. "Qualified with reserves" must not be read as "production-qualified".

## Automated checks (CI)

GitHub Actions runs on every push and pull request:

| Job | Content |
|---|---|
| standard | tests with default features |
| wal-diagnostics | tests with the `wal-diagnostics` feature |
| snapshot-fault-injection | tests with `snapshot-fault-injection,wal-fault-injection` |
| combined features | combined feature configuration |
| clippy | `rustfmt --check` (workspace and fuzz targets), `cargo check` with `-D warnings`, `clippy` with `-D clippy::allow_attributes -D clippy::allow_attributes_without_reason`, standard and combined features, validation features of the `solid-wal`, `solid-snapshot`, `solid-spsc` and `solid-mpsc` libraries; compilation of the fuzz targets |
| features | `scripts/check_each_feature.sh`: every package checked (`--all-targets`, `-D warnings`) with its default features, without them, and with each of its features enabled alone (validation features and `mut_*` mutants included) |

Code-quality policy: warnings are fixed at their cause, never silenced with `#[allow(...)]` (see `.github/copilot-instructions.md`).

## Qualification campaigns

| Campaign | Content | Result |
|---|---|---|
| E4 | 120 paired SIGKILL: strict and balanced, three scenarios around snapshot publication, worker OFF/ON | no invariant violation observed |
| E5 | 140 deterministic injections (stops at publication boundaries) | no violation observed |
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

The SIGKILL campaigns (`e4_sigkill`, `e5_inject`) are experimental benches, not tracked in git.

## Concurrency verification

- **Loom model tests** exist for the SPSC lane (`crates/solid-spsc/tests/loom_spsc.rs`, `sync` shim) and for the directory-sync proof protocol (`crates/solid-wal/tests/loom_dirsync.rs`). They validate the synchronisation properties of those models only, not file-system durability. They run with `RUSTFLAGS="--cfg loom"` and are **not part of the CI**.
- No ThreadSanitizer run and no memory-leak test have been performed.
- Unit tests of `solid-spsc` cover FIFO order, full lane, wraparound, seal, `drain_until`, single destruction of pending values and the slot guard on panic.
- Multiplexing tests (`crates/solid-engine-server/tests/pipelining.rs`, 3 modes): out-of-order responses over 256 in-flight requests, and 24 brutal disconnections with a limit of 4 connections.
- Durable-ACK boundary (`crates/solid-engine-server/tests/durable_ack.rs`): in `strict`, no success while the `fsync` of the concerned shard is held; a failed `fsync` confirms nothing and leaves the shard failed; one shard's `fsync` never releases another shard's responses; in `balanced` the response precedes the `fsync` **except for claims** (AD-4). There is no explicit `durable_seq` counter: the guarantee is structural (responses travel in the `Commit`).

No deadlock has been observed, which is not a proof of absence of deadlocks.

## Persistent formats and parsers

- **Format tests** (`tests/persistent_formats.rs`, package `solid-engine-tests`): a WAL segment written by `solid-wal` with records encoded by `solid-engine-core`, and a snapshot published by `solid-snapshot`, are compared byte for byte with their documented layout, then recovered by `solid-engine-storage`. They run with `cargo test --workspace`.
- **Fuzz targets** (`fuzz/`, cargo-fuzz layout, standalone workspace): `wal_segment` (segment framing, checksums, record decoding), `snapshot_file` (snapshot container, shard state decoding) and `protocol_frame` (framing, request and response decoding). Every input must be decoded or rejected with an error, never cause a panic. Run with `cargo +nightly fuzz run <target>` (requires `cargo-fuzz`); CI only compiles them. An initial run of 120 s per target (coverage instrumentation, without AddressSanitizer) found no crash; this is not a fuzzing campaign.

## Known reserves

- SIGKILL is not a power cut; no power-loss test.
- Linux campaigns ran on Docker Desktop (overlayfs), not on native Linux hardware. The Linux-only tests (AD-5/TCP, W8/T4, reactor) cannot run on the macOS development machine and are exercised only by CI.
- Several campaigns use a single seed or a small number of runs; run-to-run variance in benchmarks is 10 % or more.
- The multi-shard claim scan is not atomic: under heavy contention a claim can return "empty" while a job has just been pushed (the client retries).
- A claim with `wait_ms > 0` on an empty channel creates a thread; a bounded wait scheduler would be preferable under high concurrency.
- At 512 workers the bench suffers `Connection reset` whose cause is not identified.
- Shard counts up to 32 were tested; the configuration limit is 65 535 shards and has not been exercised.
- `SOLID_ENGINE_SNAPSHOT_WORKER` is experimental and must not be enabled in production.
