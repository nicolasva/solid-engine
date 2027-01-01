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

**On macOS, a red job whose log says `checksum mismatch` is not an unstable test.** Several tests kill a server that is writing and start it again; very rarely, macOS then lets the journal go on with pages of zeros, and the start is refused on purpose ([DURABILITY.md](DURABILITY.md#stopping-the-server)). The tests are left as they are, so that they show it.

Code-quality policy: warnings are fixed at their cause, never silenced with `#[allow(...)]` (see `.github/copilot-instructions.md`).

## Long campaigns (`qualification.yml`)

They run on native Linux and on macOS at every push on a `qualification/**` branch, every Monday, and by hand. [`qualification/README.md`](../qualification/README.md) gives the commands and what each campaign proves.

One complete run contains:

| Campaign | Linux x86_64 | macOS arm64 | A failure means |
|---|---|---|---|
| Kills under load | 162 runs of 12 kills, also with the previous release before or after | 90 runs of 6 kills | a confirmed operation lost in `strict`, a job invented, an old reservation accepted, a start refused. One repair is allowed: the pages of zeros of macOS (with 1.2.1, also an unfinished last record, which it does not remove) |
| Stops by a signal under a heavy load of pushes | 160 stops | 64 stops | the same; after an orderly stop, any acknowledged job lost, in `balanced` too |
| Kills during the recovery | 18 runs of 40 kills | 18 runs of 10 kills | the recovery loses something or does not converge |
| Power cuts, by a model of the page cache | 3 seeds, then a running ext4 | – | a confirmed operation lost in `strict` |
| Power cuts, 4 synchronizations removed one at a time | one run each | – | the removal is **not** detected |
| Stress with an exact account of every job | 720 runs | 99 runs | a job lost, executed twice under two valid reservations, or left at the end; a valid reservation refused, heartbeats included; with 1,024 partition keys, the first reservations of a key in another order than its pushes |
| Byte compatibility with 1.3.0, in both directions, and damaged files | 36 scenarios; 18 more with 1.2.1 | 24 scenarios, one damage out of five | a different byte, state or verdict |
| Directories divided into partitions: kills of the command, then under load, during the recovery and by a signal | 24 runs of 40 kills, 72 of 12, 12 of 40, 80 stops | 24 runs of 20 kills, 60 of 6 | the same as above; a directory that neither release can open; shards with different incarnations; a job without its partition |
| The same: power cuts, and 3 barriers of the division removed one at a time | 16 runs, then one run each | – | the same as above |
| The same: stress with an exact account of every job | 160 runs | 44 runs | the same as above |
| Ignored tests of the repository (load, SIGKILL, endurance) | 37 runs | 36 runs | a failed test |
| Full disk | 19 runs | – | a false confirmation, a shard that goes on after the failure |
| Stops under load with the SPSC lane | 20 min | – | a command lost or executed after the stop |
| Fuzzing | 6 targets, 31 min each | – | a crash, a hang, too much memory |
| Miri, ThreadSanitizer, AddressSanitizer | all their targets | – | undefined behaviour, a data race, a leak |
| Performance against 1.3.0 | every scenario, 15 or 20 blocks each | – | a result beyond a threshold |

The options of the server (reactors, direct mode, SPSC lane, rotation, two snapshot generations, one snapshot at a time, snapshot worker) go through the kills; the stress covers the first five. The seeds change at each run; every line of a result names its own.

A test that does not run is not a success: `qualification/long_tests.py list` fails when an ignored test of the repository is in no table.

## Transactional outbox (experimental)

### In PostgreSQL

The option `outbox-postgres` of the server, with real PostgreSQL servers and synthetic data. It is **qualified with reservations as an experimental feature, not for production**. Results of December 2026, before the release of 1.5.0:

| Campaign | Result |
|---|---|
| Power cuts, silent networks and kills, PostgreSQL 15 to 19, connection in TLS | 259 campaigns of 260: 1,322 power cuts, 1,354 silences. Every row had one admission, the right state and the right number of executions |
| Restores of one side or both, replacement and return of an engine | 60 campaigns of 60 |
| Jumps of the clocks, up to 2 hours | 15 campaigns of 15, 1,039 jumps |
| End of the old rows under load, 2 to 92 days kept, PostgreSQL 15, 17 and 19 | No job missing nor received twice. On machines with a slow disk, a day could not be dropped at the first call: a commit of the application lasted longer than the 0.2 s of the function. A second call is enough. The study of this case found that the function also waited for an automatic `VACUUM` of another day; it now locks only the day that it drops |
| Constant load | 40 hours in 10 runs: no job missing nor received twice, stable memory |
| Default server against 1.4.2 | 119 comparisons: 107 within the limits, 0 beyond, 12 not conclusive |

The campaign that failed stopped because the engine refused the end of a journal after a power cut ([decision Q-C10](DURABILITY.md#torn-or-doubtful-wal-tail-decision-q-c10)). Its files were not kept, so this cause is deduced from the message. The campaigns now keep them. `qualification/ext4_unsynchronized.py` has since shown how it happens, on the same kind of machine (Linux 7.0, ext4): after a power cut, the bytes that nobody had synchronized come back as zeros up to the end of their page, when another file of the disk was synchronized. The engine reads them as a record whose checksum is wrong, the message of the failure. They were never confirmed in `strict`. 150 more campaigns have passed, without a refusal of this kind.

Not established: weeks of use, a production application, a database at a real distance, a managed database, a failover to a replica, a review by someone else than the author. Some machines have delays ten times higher than the others: one of four in the last measure, with the three versions of PostgreSQL alike, and it was the only one whose disk was irregular (0.09 to 0.38 ms for one synchronization). The disk is the probable cause, not proved. Just after 2 million rows were written, one transaction of the application in a hundred also waited for more than 2.6 s.

The commands are in [`qualification/README.md`](../qualification/README.md); `ci.yml` runs the tests of the option with PostgreSQL at every push.

### In a SQLite file

The option `outbox-sqlite`, with real files and synthetic data, on one laptop (macOS, and Linux in a container), on 2027-01-01. It is **experimental, not for production**:

| Campaign | Result |
|---|---|
| Kills of the server around its commits, files kept busy, damaged ends of journals | Every row had one admission, the right state and the right number of executions |
| Power cuts of a virtual disk (ext4) | 10 campaigns of 10, 206 cuts. One more could not start, for lack of a virtual disk: it is not counted |
| Restores of the file, of the engine or of both, replacement of an engine | 4 campaigns of 4 |
| Commands killed at each of their calls to the disk, or refused by it | Each one is done or not done, and can be given again |
| Full disk, file replaced under the server, reader that stays, locks of another process | As documented |
| Constant load, 200 transactions per second | One run of 15 minutes: 180,004 jobs, none missing nor received twice, 25 MB of memory |
| 16 defects put in the code on purpose | 15 are seen by a test. The last one changes nothing that can be observed: another check of the same transaction covers it |

Two of these defects, a mark that does not wait for the disk and a read that does not wait for it, are seen by the power cuts only in some of their campaigns: one campaign that passes proves little there.

Not established: everything that is missing for PostgreSQL above, and also a long constant load, other file systems than ext4 and APFS, and a power cut of a real machine.

### In MariaDB

The option `outbox-mariadb`, with real servers of MariaDB and synthetic data, in a Linux container on one laptop, on 2027-01-01. It is **experimental, not for production**:

| Campaign | Result |
|---|---|
| The requests and the real server with MariaDB 10.11, 11.4, 11.8 and 12.3 | Every test passes with each of them, and with 11.8 and a binary log too |
| Random orders, given to the database and to the tables of the simulation | 100 sequences with each version: same answers |
| Kills and crashes of both sides, silent networks | 16 campaigns of 16 |
| Power cuts of the two disks (ext4) and silent networks | 12 campaigns of 12, 360 lives of the server, seven of the campaigns with a binary log |
| Restores by `mariadb-backup`, by a dump, and with the binary log up to a moment; replacement of an engine | 16 campaigns of 16 |
| Commands whose connection is cut at each message, or killed at each change of their files | Each one is done or not done, and can be given again |
| Full disk of the engine, full disk of the binary log, frozen database, locks of another process | As documented |
| Constant load, 200 transactions per second, with a binary log | One run of 15 minutes: 180,004 jobs, none missing nor received twice, 24 MB of memory. 1 % of the transactions of the application waited for more than one second |
| 26 defects put in the code on purpose | 23 are seen by a test. The three others change nothing that can be observed: a longer wait, or another protection of the same transaction |

Not established: everything that is missing for PostgreSQL above, and also a long constant load, a managed database, and a power cut of a real machine.

## Concurrency verification

- **Loom** explores every interleaving, within the bounds of each model, of the SPSC lane (`loom_spsc`), of its wake-up protocol together with the shared mailbox over several sleep cycles (`loom_wake_cycles`), and of the directory synchronization (`loom_dirsync`). A bounded model is not a proof of the server.
- **Negative controls** (`mut_*` features) remove one barrier, one guard or one rule at a time from `solid-spsc` and from the server. The test that must fail is named.
- **Miri** interprets the tests of `solid-spsc`, of `solid-mpsc` and of the per-shard table under many schedules: undefined behaviour, data races, leaks.
- **ThreadSanitizer and AddressSanitizer** run the tests of the queues, of the storage and of the server on Linux x86_64. `qualification/leaks.txt` names the test harnesses that leak on purpose.
- **Durable answers** (`crates/solid-engine-server/tests/durable_ack.rs`): in `strict`, no success while the `fsync` of the shard is held; a failed `fsync` confirms nothing and leaves the shard failed; one shard's `fsync` never releases another shard's responses; in `balanced` the response precedes the `fsync` **except for claims** (AD-4). There is no explicit `durable_seq` counter: the guarantee is structural (responses travel in the `Commit`).
- **Multiplexing** (`crates/solid-engine-server/tests/pipelining.rs`, 3 modes): out-of-order responses over 256 in-flight requests, and 24 brutal disconnections with a limit of 4 connections.

No deadlock has been observed, which is not a proof that there is none.

## Persistent formats and parsers

- `tests/persistent_formats.rs`: a WAL segment and a snapshot are compared byte for byte with their documented layout, then recovered. The
  same for the files of a directory divided into partitions.
- `tests/previous_release.rs`: data directories written by the released 1.2.1 server are opened with every job in its exact state, and the reservations of their previous life are refused.
- `qualification/compat.py`: the same operations give the same bytes with the previous release and with this version; each reads the directories of the other, damaged files get the same verdict. A directory divided into partitions is refused by the previous release, which changes nothing in it.
- **Fuzz targets** (`fuzz/`): `wal_segment`, `snapshot_file`, `routes_file` and `protocol_frame` read arbitrary bytes; `snapshot_crc` and `wal_replay` correct the checksums and so reach the checks behind them. Every input must be decoded or refused with an error, never cause a panic. All of them, except `protocol_frame`, read the files of an ordinary directory and of a divided one.

## Performance against the previous release

`qualification/perf.py` alternates the two servers in random order and compares them block by block. Limits: median throughput not more than 5 % lower, median p99 not more than 10 % higher. A result is *within*, *beyond* or *not conclusive*; **not conclusive is not a pass**, and a shared machine leaves many of them. The procedure for an isolated machine is in [`qualification/README.md`](../qualification/README.md#performance-needs-an-isolated-machine).

Recovery from the WAL alone uses 1 to 4 % more CPU than in 1.2.1, depending on the machine, since the split into crates (`solid_wal::reader::Frames::next` is no longer inlined across the crate boundary). `codegen-units = 1` and link-time optimization have not been evaluated.

## Planned corrections

Known limits, all present in 1.2.1 too, most serious first. Each correction changes a behaviour, so none has been made silently.

| Today | Meanwhile | Correction |
|---|---|---|
| Nothing in the engine detects a cloned or restored data directory | [procedure](DURABILITY.md#copies-clones-and-restored-backups) | an identity and a generation confirmed by an authority outside the data directory |
| macOS: a process ended abruptly under load can, very rarely, leave pages of zeros after its last record, and the start is refused | [procedure](DURABILITY.md#torn-or-doubtful-wal-tail-decision-q-c10) | none planned: pages lost by a disk look the same |
| A failed shard makes `GetJob`, `CancelJob` and `GetQueueStats` unavailable for every job | restart the server | lookup limited to the shard of a given channel and partition key |
| A client that sends its claims with `wait_ms` one after the other can receive `Overloaded` when the machine pauses for a few milliseconds; in reactor mode, so can most requests, `PushBatch` and `AckBatch` included | send again; the request was not executed ([PROTOCOL.md](PROTOCOL.md#overloaded-not-executed-can-be-sent-again)) | give the place of a request back when it ends, not when its thread is collected |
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
