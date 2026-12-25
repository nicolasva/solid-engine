# Changelog

## 1.3.0 (in preparation)

Corrections, and the storage split into independent crates. **Nothing changes on disk, on the wire or in the configuration**: this version opens the data directories of 1.2.1, 1.2.1 opens those of this version, and the existing SDKs work as they are.

### Corrected

These defects also exist in 1.2.1.

- **A shard could stop removing its finished jobs, and finally refuse every push** (`Overloaded`). Conditions: an identifier used again after the removal of its first job, then a restart. Applications with random identifiers are not concerned. Nothing to repair: the next start removes what has piled up.
- **A power cut just after the very first start could leave an empty `META`**, and every later start was refused although the journal was intact. `META` is now synchronized before it becomes visible.
- **Disk space was never given back** when the server had been killed at the exact moment of a segment creation: a second name kept the removed segment alive.
- A pointer kept by a network connection broke the aliasing rules of Rust (found by Miri), and `poll` was declared with the wrong integer size outside Linux. No effect was ever observed.
- Without default features, the memory freed by a large purge was not returned to the system.

### Changed

- New crates, used by the engine and usable alone: `solid-wal`, `solid-snapshot`, `solid-spsc`, `solid-mpsc`. Everything that was public in the crates of 1.2.1 keeps its path.
- `solid-spsc` replaces `solid-engine-spsc`, which gets no new version.
- Rust 1.95 is the minimum version. It is now declared, and tested.
- `Cargo.lock`: `serde` 1.0.230 and `pin-project-lite` 0.2.19 replace versions withdrawn by their authors.
- Each feature builds alone. The features named `mut_*` plant a defect on purpose, for the negative controls of the tests: never enable them.

### Documented

- What `balanced` can lose, and what stopping the server does ([DURABILITY.md](docs/DURABILITY.md)). **A server stopped under load can refuse to start again until an operator repairs the end of its journal**, mostly on Linux. This was already the case in 1.2.1.
- An engine embedded in another program: `Server::shutdown` can wait forever under load. The clients must stop first ([DURABILITY.md](docs/DURABILITY.md#stopping-the-server)). This was already the case in 1.2.1.
- In `strict`, the answer `duplicate: true` does not wait for the disk. The documentation of 1.2.1 said the opposite ([DURABILITY.md](docs/DURABILITY.md#answers-that-write-nothing-do-not-wait-for-the-disk)).
- Copies, restored backups and replaced directories: the engine cannot detect them and gives the same fencing tokens again. A procedure is mandatory ([DURABILITY.md](docs/DURABILITY.md#copies-clones-and-restored-backups)).
- For every error code, whether the request was executed ([PROTOCOL.md](docs/PROTOCOL.md)).
- What is tested, the planned corrections and the known reserves ([VALIDATION.md](docs/VALIDATION.md)).

## 1.2.1

First version followed by this file.
