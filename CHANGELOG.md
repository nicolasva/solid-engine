# Changelog

## Unreleased

### Added

- **Experimental: the same jobs, in a SQLite file** ([SQLITE.md](crates/solid-engine-outbox/SQLITE.md)), for an application on the machine of the server. It is another option of the build, `outbox-sqlite`, with the guarantees and the commands of a source in PostgreSQL. It contains SQLite. A source in PostgreSQL does not change, nor its tables.
- **Experimental: the same jobs, in MariaDB** 10.11 or later ([MARIADB.md](crates/solid-engine-outbox/MARIADB.md)), with the option `outbox-mariadb`. MySQL is refused.

### Corrected

- A source in PostgreSQL that had not delivered anything yet was refused at its opening, when somebody had written the mark 0 in one of its rows by hand. No job was lost nor received twice.

## 1.5.0 (2027-01-01)

**One optional and experimental addition.** Without it, nothing changes on disk, on the wire or in the configuration, and the server has no new dependency.

### Added

- **Experimental: jobs that an application writes in PostgreSQL, in its own transactions** ([README](crates/solid-engine-outbox/README.md), new crate `solid-engine-outbox`). The business data and the job are committed together or not at all, and the server admits each committed row once in the documented conditions of recovery. A job still runs *at least once*. It is an option of the build, `outbox-postgres`, that the default server does not have, and a source has to be configured and attached. It is not qualified for production.
- [A shop](examples/outbox-orders) that uses it, with Docker Compose, and its accounts after failures.

## 1.4.3 (2026-12-31)

**Two corrections in the connections of the server.** Nothing changes on disk, on the wire, in the configuration or in the public interface.

### Corrected

- **On Linux, a server that was suspended and then went on (`SIGSTOP`, `SIGCONT`) closed the connection of every client that was waiting** (every version up to 1.4.2). No acknowledged job was lost: the clients had to connect again. The read of a request now goes on after an interruption. The same function reads the answers in the Rust client.
- **When the server could not send the rest of a response, the client waited for it until the idle timeout** (`limits.idle_timeout_ms`, 5 minutes by default; every version up to 1.4.2; not with the optional reactors). The server stopped writing but left the connection open. It now closes it at once. No job is lost: those of the interrupted response become available again at the end of their lease, as after any lost connection.

## 1.4.2 (2026-12-28)

**One correction in the start of the server.** Nothing changes on disk, on the wire, in the configuration or in the public interface.

### Corrected

- **A longer retention could prevent the server from starting** (every version up to 1.4.1). When the identifier of a finished job had been used again after its trace had expired, a start with a longer `jobs.completed_retention_ms` or `jobs.dead_retention_ms` was refused: `replay refused … replay_conflict … is retained until`. Nothing was lost, and the same files opened with the former retention. Two rarer cases had the same cause: a clock that had gone back before a start, once the last snapshot was damaged, and the move of a partition. A start now follows the order of the journal, not the dates. The files do not change, and the directories that were refused open with this version.

## 1.4.1 (2026-12-27)

**Same engine as 1.4.0, line for line.** Nothing changes on disk, on the wire, in the configuration or in the public interface.

### Corrected

- A test of the repository, in none of the packages: the fuzzing target `migration_start` expected every directory that starts once to start again. A forged token can bring a shard to the last incarnation there is (4,294,967,295). The next start is then refused, as in 1.3.0, and the target now checks this refusal.

## 1.4.0 (2026-12-27)

**Without the command below, nothing changes on disk, on the wire or in the configuration**: this version and 1.3.0 open the data directories of each other.

### Added

- **A data directory can be divided into partitions** ([PARTITIONS.md](docs/PARTITIONS.md)), so that a later version can move part of a shard to another one. The server has no command for these moves yet: dividing a directory brings nothing by itself today. The division needs a stopped server, a complete copy that the command `solid-engine-server --activate-partitions --copy <directory>` compares with the directory and forces to the disk, and a confirmation that repeats the name of the directory (`--confirm-irreversible`). **There is no way back**: 1.3.0 and older refuse a divided directory, and only the copy opens with them. No start of the server and no request divides a directory.
- In a divided directory, `SOLID_ENGINE_SPSC`, `SOLID_ENGINE_REACTOR_DIRECT` and `SOLID_ENGINE_WAL_CAPACITY_BYTES` are refused at startup.
- **Partitions can move from one shard to another while the engine is stopped** ([PARTITIONS.md](docs/PARTITIONS.md#moves)), for now only with the function `solid_engine_storage::migration::migrate`. The jobs keep everything, the traces of the finished jobs included. A stop at any moment, even a power cut, leaves the whole group in one of the two shards: the next start of the server ends the move or forgets it.
- For programs that use the crates: `solid_engine_core::partition`, `solid_engine_core::record::LogBatch`, `solid_engine_storage::activation`, `migration` and `routes`. No public type has a new variant or a new field, and `lock_data_dir` refuses a divided directory: a program compiled against 1.3.0 cannot write in one by mistake.

### Changed

- A SIGTERM or SIGINT received during the start lets the start finish, then stops the server in order, with exit code 0. Before, it ended the process like a crash. A second signal still ends it at once.

## 1.3.0 (2026-12-26)

Corrections, and the storage split into independent crates. **Nothing changes on disk, on the wire or in the configuration**: this version opens the data directories of 1.2.1, 1.2.1 opens those of this version, and the existing SDKs work as they are.

### Corrected

These defects also exist in 1.2.1.

- **In `strict`, `duplicate: true` could come before the job was on the disk**, and a crash could then lose a job that its producer believed safe. This answer now waits, like the one of the first push.
- **A server killed while it was writing could refuse to start again until an operator repaired the end of its journal**, mostly on Linux. The start now removes the record that was being written, when its bytes prove that it was never finished, and keeps them in `cut-<segment>-<offset>`. Every other doubtful end stays refused, one rare end of macOS included ([DURABILITY.md](docs/DURABILITY.md#torn-or-doubtful-wal-tail-decision-q-c10)).
- **A shard could stop removing its finished jobs, and finally refuse every push** (`Overloaded`). Conditions: an identifier used again after the removal of its first job, then a restart. Applications with random identifiers are not concerned. Nothing to repair: the next start removes what has piled up.
- **A power cut just after the very first start could leave an empty `META`**, and every later start was refused although the journal was intact. `META` is now synchronized before it becomes visible.
- **Disk space was never given back** when the server had been killed at the exact moment of a segment creation: a second name kept the removed segment alive.
- `Server::shutdown`, for an engine embedded in another program, waited forever when the mailbox of a shard was full.
- After a failed write, the first read of the shard could still show the refused operation. It now answers `Internal`, like the following ones.
- A journal with records missing just before its last segment, still empty, was opened without a word. The start is now refused.
- With the experimental rotation by size, a power cut just after a crash could make the directory impossible to open.
- If the internal thread that collects the finished waits died, the place of a wait still in its queue was given back too early. Nothing makes this thread die outside the tests.
- A pointer kept by a network connection broke the aliasing rules of Rust (found by Miri), and `poll` was declared with the wrong integer size outside Linux. No effect was ever observed.
- Without default features, the memory freed by a large purge was not returned to the system.

### Changed

- **SIGTERM and SIGINT stop the server in order**: the admitted requests are finished, every journal is written and synchronized, and the exit code is 0. If a journal has failed (full disk, I/O error), the server says which one and the exit code is 1; a program that embeds the engine reads it in `Engine::failed_journals`. Before, they ended the server like a crash, and `balanced` lost what was not written yet. There is no time limit: check the delay that your supervisor leaves. A second signal ends the process without waiting ([DURABILITY.md](docs/DURABILITY.md#stopping-the-server)).
- New crates, used by the engine and usable alone: `solid-wal`, `solid-snapshot`, `solid-spsc`, `solid-mpsc`. Everything that was public in the crates of 1.2.1 keeps its path.
- `solid-spsc` replaces `solid-engine-spsc`, which gets no new version.
- Rust 1.95 is the minimum version. It is now declared, and tested.
- `Cargo.lock`: `serde` 1.0.230 and `pin-project-lite` 0.2.19 replace versions withdrawn by their authors.
- Each feature builds alone. The features named `mut_*` plant a defect on purpose, for the negative controls of the tests: never enable them.

### Documented

- What `balanced` can lose, and what stopping the server does ([DURABILITY.md](docs/DURABILITY.md)).
- Copies, restored backups and replaced directories: the engine cannot detect them and gives the same fencing tokens again. A procedure is mandatory ([DURABILITY.md](docs/DURABILITY.md#copies-clones-and-restored-backups)).
- For every error code, whether the request was executed ([PROTOCOL.md](docs/PROTOCOL.md)).
- What is tested, the planned corrections and the known reserves ([VALIDATION.md](docs/VALIDATION.md)).

## 1.2.1

First version followed by this file.
