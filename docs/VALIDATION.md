# Validation and known reserves

This page lists what is checked, how to run it again, and what is **not** established. "Qualified with reserves" must not be read as "production-qualified". Earlier campaigns are in [VALIDATION_HISTORY.md](VALIDATION_HISTORY.md).

## Checks at every push (`ci.yml`)

GitHub Actions runs them on every push to `main` and to the qualification branches, and on every pull request. Linux is `ubuntu-latest` on x86_64, macOS is `macos-latest` on arm64, Rust is 1.97.1 unless stated.

| Job | Content |
|---|---|
| standard | `cargo test --release --workspace`, default features, `tests/persistent_formats.rs` and `tests/previous_release.rs` included |
| minimum Rust version | the same tests with the `rust-version` of the workspace (1.95) |
| macOS | the same tests, and clippy on the code that Linux does not compile |
| feature tests, Linux and macOS | `scripts/run_feature_tests.sh`: every test target that needs a feature, with exactly the features it declares, then the unit tests of every library with each feature alone; a target without a test is a failure. `scripts/run_isolated_lib_tests.sh`: the unit tests that need a process of their own |
| snapshot-fault-injection, wal-diagnostics, combined features | storage and server tests with these features |
| Loom models and negative controls | `scripts/run_loom.sh`: 10 models, their number is checked. `scripts/run_negative_controls.sh`: 13 planted defects, each must be detected by a named test which passes without it |
| features | `scripts/check_each_feature.sh`: every package without features, with its default ones, and with each feature alone; no warning |
| clippy | formatting, compiler and clippy warnings as errors, no `#[allow]`, a `SAFETY` comment on every `unsafe` block, documentation without warning, fuzz targets and campaign tools included |

**A red job whose log says `repair not proven safe` (on macOS, also `checksum mismatch`) is not an unstable test.** Several tests kill a server that is writing and start it again; rarely, the signal cuts the last record and the start is refused. This is the second line of the [planned corrections](#planned-corrections). The tests are left as they are, so that they show it. In the same way, the power cut campaign can meet the fourth line (`sequence gap`, configurations with small segments).

Code-quality policy: warnings are fixed at their cause, never silenced with `#[allow(...)]` (see `.github/copilot-instructions.md`).

## Long campaigns (`qualification.yml`)

They run on native Linux and on macOS at every push on a `qualification/**` branch, every Monday, and by hand. [`qualification/README.md`](../qualification/README.md) gives the commands and what each campaign proves.

One complete run contains:

| Campaign | Linux x86_64 | macOS arm64 | A failure means |
|---|---|---|---|
| Kills under load | 162 runs of 12 kills, also with 1.2.1 before or after | 90 runs of 6 kills | a confirmed operation lost in `strict`, a job invented, an old reservation accepted, a start refused for another reason than an unfinished last record |
| Stops by a signal under a heavy load of pushes | 160 stops | 64 stops | the same |
| Kills during the recovery | 18 runs of 40 kills | 18 runs of 10 kills | the recovery loses something or does not converge |
| Power cuts, by a model of the page cache | 3 seeds, then a running ext4 | – | a confirmed operation lost in `strict` |
| Power cuts, 4 synchronizations removed one at a time | one run each | – | the removal is **not** detected |
| Stress with an exact account of every job | 576 runs | 81 runs | a job lost, executed twice under two valid reservations, or left at the end |
| Byte compatibility with 1.2.1, in both directions, and damaged files | 36 scenarios | 24 scenarios, one damage out of five | a different byte, state or verdict |
| Ignored tests of the repository (load, SIGKILL, endurance) | 37 runs | 36 runs | a failed test |
| Full disk | 19 runs | – | a false confirmation, a shard that goes on after the failure |
| Stops under load with the SPSC lane | 20 min | – | a command lost or executed after the stop |
| Fuzzing | 5 targets, 31 min each | – | a crash, a hang, too much memory |
| Miri, ThreadSanitizer, AddressSanitizer | all their targets | – | undefined behaviour, a data race, a leak |
| Performance against 1.2.1 | every scenario, 15 or 20 blocks each | – | a result beyond a threshold |

The options of the server (reactors, direct mode, SPSC lane, rotation, two snapshot generations, one snapshot at a time, snapshot worker) go through the kills; the stress covers the first five. The seeds change at each run; every line of a result names its own.

A test that does not run is not a success: `qualification/long_tests.py list` fails when an ignored test of the repository is in no table.

## Concurrency verification

- **Loom** explores every interleaving, within the bounds of each model, of the SPSC lane (`loom_spsc`), of its wake-up protocol together with the shared mailbox over several sleep cycles (`loom_wake_cycles`), and of the directory synchronization (`loom_dirsync`). A bounded model is not a proof of the server.
- **Negative controls** (`mut_*` features) remove one barrier, one guard or one rule at a time from `solid-spsc` and from the server. The test that must fail is named.
- **Miri** interprets the tests of `solid-spsc`, of `solid-mpsc` and of the per-shard table under many schedules: undefined behaviour, data races, leaks.
- **ThreadSanitizer and AddressSanitizer** run the tests of the queues, of the storage and of the server on Linux x86_64. `qualification/leaks.txt` names the test harnesses that leak on purpose.
- **Durable answers** (`crates/solid-engine-server/tests/durable_ack.rs`): in `strict`, no success while the `fsync` of the shard is held; a failed `fsync` confirms nothing and leaves the shard failed; one shard's `fsync` never releases another shard's responses; in `balanced` the response precedes the `fsync` **except for claims** (AD-4). There is no explicit `durable_seq` counter: the guarantee is structural (responses travel in the `Commit`).
- **Multiplexing** (`crates/solid-engine-server/tests/pipelining.rs`, 3 modes): out-of-order responses over 256 in-flight requests, and 24 brutal disconnections with a limit of 4 connections.

One stop that never ends is known, for an engine embedded in another program ([planned corrections](#planned-corrections)). No other deadlock has been observed, which is not a proof that there is none.

## Persistent formats and parsers

- `tests/persistent_formats.rs`: a WAL segment and a snapshot are compared byte for byte with their documented layout, then recovered.
- `tests/previous_release.rs`: data directories written by the released 1.2.1 server are opened with every job in its exact state, and the reservations of their previous life are refused.
- `qualification/compat.py`: the same operations give the same bytes with 1.2.1 and with this version; each reads the directories of the other, damaged files get the same verdict.
- **Fuzz targets** (`fuzz/`): `wal_segment`, `snapshot_file` and `protocol_frame` read arbitrary bytes; `snapshot_crc` and `wal_replay` correct the checksums and so reach the checks behind them. Every input must be decoded or refused with an error, never cause a panic.

## Performance against the previous release

`qualification/perf.py` alternates the two servers in random order and compares them block by block. Limits: median throughput not more than 5 % lower, median p99 not more than 10 % higher. A result is *within*, *beyond* or *not conclusive*; **not conclusive is not a pass**, and a shared machine leaves many of them. The procedure for an isolated machine is in [`qualification/README.md`](../qualification/README.md#performance-needs-an-isolated-machine).

Recovery from the WAL alone uses 1 to 4 % more CPU than in 1.2.1, depending on the machine, since the split into crates (`solid_wal::reader::Frames::next` is no longer inlined across the crate boundary). `codegen-units = 1` and link-time optimization have not been evaluated.

## Planned corrections

Known limits, all present in 1.2.1 too, most serious first. Each correction changes a behaviour, so none has been made silently.

| Today | Meanwhile | Correction |
|---|---|---|
| `strict`: the answer `duplicate: true` to a push received twice does not wait until the first one is on the disk | [push another job on the same shard](DURABILITY.md#answers-that-write-nothing-do-not-wait-for-the-disk) before relying on it | make this answer wait for the WAL writer, like the one of the first push |
| A signal under load can cut the last record of the WAL, mostly on Linux, and the engine refuses to start | [Stopping the server](DURABILITY.md#stopping-the-server), then the [procedure](DURABILITY.md#torn-or-doubtful-wal-tail-decision-q-c10-option-a) | orderly stop, and removal of the last record when its bytes prove that it was never finished |
| SIGTERM and SIGINT end the server like a crash: `balanced` loses the operations that were not written | [Stopping the server](DURABILITY.md#stopping-the-server) | orderly stop: no new request, the admitted ones answered, every WAL written and synchronized, within a time limit |
| Rotation by size (`SOLID_ENGINE_WAL_ROTATE_BYTES`, experimental, off by default): after a crash, the recovery can open a new segment before the end of the previous one is synchronized. A power cut in the next seconds leaves a hole in the journal, and the start is refused | leave this option off | count the records found at the opening as not synchronized |
| After a failed WAL write, the first read of the shard can still show the refused operation; the following ones answer `Internal` | read the state after the restart only ([DURABILITY.md](DURABILITY.md#unknown-result-after-a-persistence-error)) | look at the state of the writer before answering a read |
| Engine embedded in another program: `Server::shutdown` never ends if the mailbox of a shard is full at that moment | [stop the clients first](DURABILITY.md#stopping-the-server) | wait for a place in the mailbox to give the order |
| A segment that has disappeared is not noticed while the last one is still empty | [copy the directory of a shard as a whole](DURABILITY.md#torn-or-doubtful-wal-tail-decision-q-c10-option-a) | refuse the start when the name of the last segment is beyond the next expected record |
| Nothing in the engine detects a cloned or restored data directory | [procedure](DURABILITY.md#copies-clones-and-restored-backups) | an identity and a generation confirmed by an authority outside the data directory |
| A failed shard makes `GetJob`, `CancelJob` and `GetQueueStats` unavailable for every job | restart the server | lookup limited to the shard of a given channel and partition key |
| A client that sends its claims with `wait_ms` one after the other can receive `Overloaded` when the machine pauses for a few milliseconds; in reactor mode, so can `GetJob` and `CancelJob` | send again; the request was not executed ([PROTOCOL.md](PROTOCOL.md#overloaded-not-executed-can-be-sent-again)) | give the place of a request back when it ends, not when its thread is collected |
| Reactor mode without fusion: subscriptions are refused | `ClaimBatch`, or the default threads | serve them, or refuse this configuration at start |
| Reactor mode: a failure to register the wake-up descriptor at start is ignored | – | refuse to start |
| Reactor mode, engine embedded in another program: each stop leaves two descriptors open per reactor | do not start and stop engines in a loop in one process | close them with the last thread that can use them |

## Known reserves

- **Power cuts** are covered by a model (every write not covered by a completed synchronization disappears) and by the copy of the block device of a running ext4. No physical machine has been unplugged, and no campaign covers a disk that confirms a synchronization without doing it.
- **Platforms.** The Linux results come from virtual machines of GitHub (x86_64), not from production hardware; the macOS results from the same kind of machines and from a shared laptop. 32-bit systems are not supported: the declarations of the system calls are written for 64 bits.
- **Performance** has not been measured on an isolated machine: the comparisons that are not conclusive are open.
- **Experimental modes**: reactors, fusion, SPSC lane, rotation by size and `SOLID_ENGINE_SNAPSHOT_WORKER` go through the same campaigns, but stay disabled by default and must not be enabled in production.
- The Miri and Loom results hold for the isolated components and within their bounds; the sanitizers only see what the tests execute.
- The multi-shard claim scan is not atomic: under heavy contention a claim can return "empty" while a job has just been pushed (the client retries).
- A claim with `wait_ms > 0` on an empty channel creates a thread; a bounded wait scheduler would be preferable under high concurrency.
- At 512 workers the bench suffers `Connection reset` whose cause is not identified.
- Shard counts up to 64 were tested; the configuration limit is 65 535 shards and has not been exercised.
