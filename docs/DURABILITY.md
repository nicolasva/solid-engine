# Durability

Each shard owns its WAL. In `balanced` and `strict`, one dedicated thread per shard writes and synchronises it: the shard thread never waits for the disk itself.

## Modes and contracts

| Mode | When a response is sent | Possible loss after a crash |
|---|---|---|
| `memory` | after the in-memory mutation | everything |
| `balanced` | **Claim, ClaimBatch, ClaimDispatch (Hyperlane)**: after the `fsync` that covers the reservation record (AD-4). **All other operations** (push, ack, ...): after the mutation, **before** the `fsync` (periodic `fsync` every `sync_interval_ms`) | confirmed non-claim operations that were not on the disk yet, **without any guaranteed bound** (see [What `balanced` can lose](#what-balanced-can-lose)) |
| `strict` | every mutation: after the `fsync` of the batch containing it (group commit). An answer that writes nothing does not wait, except `duplicate: true` ([below](#answers-that-write-nothing-do-not-wait-for-the-disk)) | no confirmed operation |

### AD-4: reservations are durable before they are answered

In `balanced` and `strict`, a reservation is usable only after the synchronisation that covers its record. A shard batch that contains a `Claim` record is therefore committed (group commit) before any response of that batch is released; other `balanced` batches keep the asynchronous append. Consequences:

- a worker never holds a lease/fencing token that a crash can erase;
- `balanced` claim throughput is bounded by the cost of a durable sync (about 3.5–4 ms for `F_FULLFSYNC` on macOS), see [BENCHMARKS.md](BENCHMARKS.md);
- benchmarks of `balanced` taken before commit `ddd32b7` are obsolete (see [BENCHMARK_HISTORY.md](BENCHMARK_HISTORY.md));
- the lease starts when the shard makes the reservation, not when the answer arrives. If the disk stalls for longer than the lease, the claim is answered with a lease that is already over: its ack is refused (`StaleReservation`) and the job is delivered again. Choose leases longer than the worst pause of the disk plus the execution time.

### Answers that write nothing do not wait for the disk

An answer waits for the `fsync` only if its request changed something. In `strict` too, an empty claim, a refusal (`StaleReservation`, `InvalidState`, `NotFound`) and every read come from the memory at once. The memory may hold operations that are not on the disk yet: if the server stops at that moment, what the answer showed can disappear.

**One exception in `strict`: `duplicate: true`.** After a lost connection, a producer sends its push again while the first one can still be waiting for the disk. The answer therefore waits for the `fsync` that covers the first push, and fails with it: the job is durable. When everything is already on the disk, it waits for nothing. In `balanced`, `duplicate: true` proves no more than the answer to a first push.

Up to version 1.2.1, this answer did not wait, in `strict` either.

### Detailed contract

| | `strict` | `balanced` |
|---|---|---|
| Response timing | after the batch `fsync` | claims: after the `fsync`; other operations: after the write to the writer queue, **before** the `fsync` |
| Lost acknowledgement after a process crash (SIGKILL) | none in the campaigns | **possible for non-claim operations**: any confirmed operation not yet on disk. Up to 88 % of the acknowledged pushes in the measurements below, all of them absent from the disk |
| Loss window | no confirmed operation loss is expected after a successful `fsync`, subject to what the file system and hardware actually guarantee | the lag of the WAL writer, which depends on the load and on the disk; `sync_interval_ms` is **not** a loss bound |
| Corruption | CRC32 per frame; no corruption or sequence break detected in the campaigns | same |

The `strict` contract relies on operating-system and hardware semantics; see "Limits".

### What `balanced` can lose

`balanced` promises **no bound**. An acknowledged push, ack, nack, cancel or lease extension is lost when the process stops before the WAL writer has written it, or when the machine stops before the `fsync`. What is lost is the lag of the writer. Under a sustained load faster than the disk, this lag grows to hundreds of thousands of records per shard; a crash of the process alone is enough to lose them.

| Situation, 4 shards, small payloads | Acknowledged pushes | Lost |
|---|---|---|
| process ended by a signal after 0.2 to 0.5 s of load, 1 or 4 shards | 36,000 to 1.6 million | 26 to 88 % |
| the same on Linux (x86_64, ext4), 240 stops | 16,000 to 776,000 | 0 to 79 %, median 9 % |
| the same after 1.5 s of load, 8 producers | 123,000 to 129,000 | 0.4 to 0.6 % |
| SIGKILL, same load, busy disk | 105,000 to 114,000 | 26 to 38 % |
| SIGKILL after 30 s, 500,000 pushes per second requested | 4.7 to 14.9 million | 0.06 to 41 % |
| the same situations in `strict` | 800 to 3.2 million | **0** |

These are observations, on one machine (macOS, shared SSD) unless stated otherwise, **not limits**. A part of them was made with SIGTERM, which ended the process at once up to version 1.2.1; it now stops the server in order and loses nothing. `SOLID_MAX_PENDING_WAL_BYTES` limits the memory of the lag (64 MiB per shard by default); a lower value reduces what can be lost, but it has not been qualified as a loss bound.

Use `strict` whenever an acknowledged operation must survive, in particular when a job triggers a payment or another effect that cannot be repeated or forgotten.

### Stopping the server

**SIGTERM and SIGINT stop the server in order.** New connections are refused. On the open ones, the requests already admitted are finished and the later ones receive `ShuttingDown`. Every WAL is then written and synchronized, and the process ends with exit code 0: **nothing that was acknowledged is lost, in `balanced` either** (`memory` keeps nothing, as always).

- The server prints `stopping: …`, then `stopped`.
- **If a WAL has failed** (full disk, I/O error, before the stop or during it), the last message is `stopped, but a journal failed: shard …` and the exit code is 1. The contract is then the one of a [persistence error](#unknown-result-after-a-persistence-error): `strict` loses nothing that was acknowledged, `balanced` loses the operations that were still waiting for the disk.
- **There is no time limit**: the stop lasts as long as the disk needs for the WAL and the snapshots that are waiting. `SOLID_MAX_PENDING_WAL_BYTES` limits the first ones (64 MiB per shard by default). Give the supervisor a longer delay than that (`TimeoutStopSec` of systemd, `terminationGracePeriodSeconds` of Kubernetes), or it will end the process abruptly.
- **A second signal ends the process without waiting for the WALs**, when the stop lasts too long. The kernel sets two limits: the first process of a container ignores this second signal (send SIGKILL), and on Linux a process that waits for the disk ends only when the disk answers, whatever the signal.
- **A signal that arrives during the start** lets the start finish, then stops the server in the same way. A second one ends the process at once, as a crash during a start would: the next start does the same work again.
- A connection can close before its last answers arrive: their result is unknown, as after any lost connection ([PROTOCOL.md](PROTOCOL.md)).
- The jobs being executed are delivered again after the restart, as after a crash. Stop the workers first to avoid it.

**An abrupt end** (SIGKILL, second signal, out-of-memory killer, crash) keeps the contract of each mode: `strict` loses nothing that was acknowledged; `balanced` loses the operations that the writer had not written yet, as shown above. It can also cut the record that was being written; the next start removes this record by itself ([below](#torn-or-doubtful-wal-tail-decision-q-c10)). **On macOS, one end stays refused, and needs an operator**: very rarely, the file goes on after the cut with pages of zeros (3 stops out of 1,232 under a heavy load of pushes, both signals together, when SIGTERM was still abrupt). Watch for the exit code 2 and the message `failed to start: shard … storage corruption`: an automatic restart does not repair anything.

**An engine embedded in another program** stops in the same way with `Server::shutdown`: when the call returns, every acknowledged operation is written and synchronized, unless `Engine::failed_journals` names a shard.

## Persistence architecture

- **Shards**: each shard owns its state, its thread (`shard-N`) and its WAL (`<data_dir>/shard-N/`). It applies commands in memory and journals the mutations.
- **WAL writer** (`balanced`, `strict`): one thread per shard receives record batches, writes them sequentially (frame = 32-byte header + payload + 4-byte CRC32) and synchronises. In `strict`, responses travel with the batch and are released after the `fsync`.
- **Snapshots**: every `snapshot_every_records` records the shard encodes its state; the writer publishes it atomically (`.tmp` file, `sync_all`, `rename`, directory sync) and then removes the WAL segments that became useless.
- **Recovery** (`recover_shard`), in this order:
  1. loads the most recent valid snapshot (a corrupted snapshot is tolerated only if the remaining WAL covers the required history);
  2. replays the WAL after the snapshot sequence;
  3. **refuses to start** on any doubtful tail or anomaly (see below); nothing has been written or removed at this point;
  4. durably records the new incarnation, then removes the `.tmp` files (interrupted snapshots, never visible) and the record that a signal cut, if there is one ([below](#torn-or-doubtful-wal-tail-decision-q-c10));
  5. durably invalidates the reservations (leases) of the previous incarnation before any answer: a job reserved before the crash becomes available again (at-least-once delivery). This synchronisation also covers the records that the previous process had written without synchronising them.

A data directory can also be divided into **partitions**, by an explicit command and without any way back: its records and snapshots then have their own forms, that 1.3.0 and older refuse. When a stop has interrupted a move of partitions from one shard to another, the next start ends it before it opens a shard. The contracts of this page are the same ([PARTITIONS.md](PARTITIONS.md)).

Create the data directory **before** the first start, on the final file system: the engine synchronises everything it creates inside, but not the entry of the data directory in its parent.

### Torn or doubtful WAL tail (decision Q-C10)

SolidEngine does **not** repair a doubtful WAL tail automatically. An incomplete record, a short record header, a wrong CRC (including on the last record) or a truncated segment header makes recovery fail with an explicit `Corrupt` error: startup is refused and the WAL is left byte for byte intact so that the operator can inspect it. The reason is that a torn tail and a corrupted tail that hides a confirmed record cannot be told apart safely. Other anomalies (sequence gap, corrupted older segment, invalid snapshot with no alternative) are also `Corrupt`.

**One end is not doubtful: the record that the process was writing when a signal ended it.** The system stops such a `write` between two memory pages. The record was never synchronized, so never confirmed in `strict`, and its content is lost in every mode. The start removes it, only when all of this is true:

- the segment is the last one of the shard, and its size is a multiple of 4,096 bytes;
- every record before the cut is valid, and the history has no gap;
- the bytes present are the beginning of the header of the next record, as far as they go;
- it is not a complete record of which only the length is damaged.

The bytes removed are kept beside the segment, in `cut-<segment>-<offset>`, and the server prints one line:

```text
wal shard 0: record 1754 was being written when the process ended: 76 bytes removed after offset 290740 of <data_dir>/shard-0/wal-00000000000000000001.log, kept in <data_dir>/shard-0/cut-wal-00000000000000000001.log-290740
```

The engine never reads this file again; delete it when you want. The format does not change: an earlier release opens the directory.

Tests: `doubtful_tail_is_refused_and_bytes_are_preserved` in `crates/solid-engine-storage/src/tests.rs`, `a_record_cut_between_two_pages_is_unfinished` and `a_doubtful_end_is_never_an_unfinished_record` in `crates/solid-wal/src/reader.rs`.

**What the operator does when a start is refused.** Such a tail happens in normal use: after a power cut, after a full disk and, on macOS, very rarely when a signal ends the process while it writes ([Stopping the server](#stopping-the-server)). The message names the shard, the segment and the offset:

```text
failed to start: shard 0: storage corruption: wal-00000000000000000001.log: incomplete record at offset 287508 (need 164, have 90), repair not proven safe
```

1. Stop whatever restarts the server in a loop, and **copy the whole data directory** before touching it.
2. Find the cause: power cut, full disk, errors of the disk in the kernel log, or, on macOS, process ended by a signal. If the disk reported errors, replace it and restore a copy instead of repairing.
3. Cut the segment only if it is the **last** one of the shard and the damage reaches the end of the file: `truncate -s 287508 <data_dir>/shard-0/wal-00000000000000000001.log` (the offset of the message). In `strict`, a record cut by a power cut or by a full disk had not been confirmed. In `balanced`, the operations after the offset are lost, as after any crash.
4. A wrong checksum or an implausible length at the end of the last segment can come from a power cut (the file system kept the size but not the content), from a signal on macOS (the size of the file is a multiple of 16,384 bytes and its last page holds only zeros), **or** hide a confirmed record. Nothing in the file separates these cases with certainty: compare with what the clients know before cutting.
5. Never cut an older segment, never edit a snapshot, and never remove or rewrite `INCARNATION` ([INCARNATION.md](INCARNATION.md)): restore a copy.
6. Start again. The line `shard 0 recovered … (last sequence N, replayed M)` gives the last operation kept. Several shards can be damaged at the same time: the next start then names the next one.

**What is not detected.** If a disk that does not honour `fsync` gives back a journal cut exactly between two records, the engine sees an older but valid journal: it starts normally and nothing reports the missing operations, when this cut is in the last segment. A segment that has disappeared (deleted, forgotten in a copy) is refused as a `sequence gap`, unless it was the last one. Always copy the directory of a shard as a whole.

The channel registry has its own rule: an incomplete body at the end of the file is a never-confirmed tail (publication follows the sync), whereas a complete record or header with an invalid CRC is refused as corruption.

> The earlier fault campaign B1 (below) was run before this decision and described a tail truncation by recovery. Its figures are kept as history. The test `c2_b1_partial_wal` now checks the present rule on a full disk: the start is refused, the bytes stay intact, and the procedure above gives back every confirmed operation.

## Unknown result after a persistence error

When a WAL write or `fsync` fails, the shard enters **fail-stop**: every command it receives afterwards is refused with `Internal`, it no longer expires leases nor mutates its state, until restart. An `Internal` response caused by a persistence failure must be read as an **unknown result**, not as a cancellation. The operation may:

- not have been journaled;
- have been partially written without forming a valid record;
- have been fully journaled and reappear after restart although the client received an error.

To settle an unknown result, the client replays the operation idempotently (same `job_id`, same channel and partition key, see [PROTOCOL.md](PROTOCOL.md)) or checks the state (`GetJob`) **after the restart of the server**: everything the restarted server shows is on the disk, because its start synchronises what it has read. Before the restart, `GetJob` proves nothing: as soon as the failure is known, every read of this shard answers `Internal`; a read made just before can have shown an operation that did not reach the disk. A failed shard does not publish a snapshot containing unjournaled mutations (tests B1/B2). Other possible causes of `Internal` do not carry this guarantee.

**When one shard has failed and the others work.** Push, claim, ack, nack and lease extension continue on the healthy shards. `GetJob`, `CancelJob` and `GetQueueStats` ask every shard, because the engine cannot know where a job is: they answer `Internal` for **every** job until the restart, and change nothing. This is deliberate: an incomplete search must not answer "not found". After the restart, every confirmed job is back (test `c1c_w3f_shard_unavailable`).

**After a failed `fsync`, restart the machine, not only the engine** (or unmount and mount the file system again). The kernel can keep in its page cache records that never reached the disk: a server restarted on the same machine would read them, confirm them, and lose them at the next power cut. Check the disk first.

In `balanced`, non-claim ACKs precede the write: acknowledged operations can be lost if the writer fails late, and pushes can still be accepted between the writer failure and its detection (late-detection window). Experimental measurements (B2 tests, delayed writer with 60 KB payloads): 18 to 60 acknowledged jobs lost, 1 to 19 pushes accepted after injection. These are not upper bounds. They were made before the shard looked at the state of its writer at the start of each turn; it now accepts nothing more once the writer has recorded its failure.

### Fault campaigns C2-F case B (engine unchanged, tests ignored by default: `c2_b1_partial_wal`, `c2_b2_snapshot_failstop`)

- **B1**, ENOSPC on tmpfs, 12 `strict` scenarios: partial write actually produced in 12/12; 0 confirmed job lost, 0 duplicate, 0 sequence gap; valid prefix kept, second restart identical; jobs refused but present after restart in 7 of 12 scenarios.
- **B2**, `INJECT_IO_ERROR` with and without `SOLID_ENGINE_SNAPSHOT_WORKER=1`, `strict` and `balanced`: no never-journaled job became durable (16/16 runs).
- **Not demonstrated**: zero bytes written and complete record without confirmation (pure B1.1, B1.3, tmpfs writing by pages); the `SnapDone` / WAL failure order of B2.3 is only observed through timing; B2.2 in `strict` without worker never had a snapshot in flight; no partial append in B2; no snapshot fault combined with a WAL failure; a single shard. The window between in-memory mutation and failure detection is not removed: within the tested scope it only produces unknown results.

## Copies, clones and restored backups

**One lineage of data, one active server.** The identity that makes old reservations invalid (the *incarnation*) is stored in the data directory. A copy of the directory therefore continues with the same numbers as the original, and the engine cannot see that it is a copy. Three collisions are demonstrated (`e2e shared`, in `qualification/`):

- the original and its clone, both running, give the **same** reservation and the **same** fencing token to two workers, and each server accepts the ack meant for the other one;
- after an older copy is restored, a reservation made before the restore is refused at first, then **accepted** as soon as the same job has been claimed again, because the same token is issued a second time;
- after a lost directory is replaced by an empty one, the same jobs sent again get the same reservations and the same tokens (rule 6).

`LOCK` only prevents two servers from opening the same directory on the same machine. The rules below are therefore the responsibility of the operator:

1. Never start a copy (snapshot of a volume, virtual machine, backup, replica) while the original can still run or restart. For a test, use a copy that no real worker can reach.
2. Copy a directory only while its server is stopped, or from an atomic snapshot of the volume.
3. Before restoring: stop the old server for good, then **every** worker and producer.
4. For each shard, find the last incarnation of the lost server in its log (`shard 0: incarnation 7 établie durablement`). Start and stop the restored server, without any client, until it prints a **greater** incarnation for every shard: each start adds one. In a directory divided into partitions, each start gives the same incarnation to all the shards, above the highest one. Old reservations are then refused for good. If the old log is lost, count the starts since the copy and add a wide margin; if that is impossible, no worker that ran before the restore may ever come back.
5. What happened after the copy is lost: jobs pushed later are missing, and jobs finished later are ready again and **will be executed again**. Compare with the external effects (payments, e-mails) before letting the workers in.
6. **An empty directory that replaces a lost one is a restore too.** Its incarnation starts again at 1: when the producers send the same jobs again, the first claims carry the same reservations and the same tokens as at the time of the first directory, and the ack of an old worker is accepted. Apply rules 3 to 5.

These rules are a procedure, not a protection of the engine. A protection needs an authority that is not restored with the data; it is not part of this version.

## Recovery time (RTO): what was measured

These values are **state reconstruction times after SIGKILL in test benches**, not a guaranteed RTO. A production RTO also includes failure detection, process restart and return to service, none of which is measured here.

| Bench | Data | Observed recovery time |
|---|---|---|
| E4, SIGKILL, 16-byte payloads | a few hundred to a few thousand records per shard | 5 to 6 ms |
| SIGKILL, 32 and 64 KB payloads | a few tens of MB of WAL in total | 10 to 40 ms |
| Performance bench, snapshots ≈ 23–25 MB in total, 2 shards | snapshot + WAL of a few hundred to a few thousand records | ≈ 58 to 64 ms |

Environment: Linux (Docker Desktop, 6 CPUs allocated, overlayfs), 2 shards, a single seed for the SIGKILL campaigns. Recovery time grows with snapshot and WAL size; it must not be extrapolated to multi-GB volumes.

## Limits

- **SIGKILL is not a power cut.** After a kill, the kernel keeps the writes already handed to the page cache; only the one in progress can be cut. Power cuts are covered by a model (`qualification/powercut.py`: every write not covered by a completed synchronisation disappears) and by a copy of the block device of a running ext4 (`qualification/ext4_power_cut.sh`). No physical machine has been unplugged.
- **`fsync` semantics**: the WAL uses `File::sync_data`, snapshots use `sync_all`. With the Rust 1.97.1 standard library they call `fsync`/`fdatasync` on Linux and **`fcntl(F_FULLFSYNC)` on macOS** (checked in that `std` version's sources). Real durability then depends on the file system, the disk write cache and virtualisation.
- **No campaign ran on production storage.** The present campaigns use virtual machines of GitHub (Linux x86_64, macOS arm64), a container and a laptop; the older figures of this page come from Docker Desktop (overlayfs).
- Each run of a campaign tries one seed per configuration. A green run does not demonstrate the absence of rare failures.
- Latencies measure the ACK, not persistence. Bench throughputs are not guarantees.
- In `balanced`, I/O errors are detected asynchronously; a few responses can be sent before detection.
- WAL back-pressure and its limits: see [CONFIGURATION.md](CONFIGURATION.md).

Qualification campaigns and their reserves: [VALIDATION.md](VALIDATION.md).
