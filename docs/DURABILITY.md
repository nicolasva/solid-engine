# Durability

Each shard owns its WAL. In `balanced` and `strict`, one dedicated thread per shard writes and synchronises it: the shard thread never waits for the disk itself.

## Modes and contracts

| Mode | When a response is sent | Possible loss after a crash |
|---|---|---|
| `memory` | after the in-memory mutation | everything |
| `balanced` | **Claim, ClaimBatch, ClaimDispatch (Hyperlane)**: after the `fsync` that covers the reservation record (AD-4). **All other operations** (push, ack, ...): after the mutation, **before** the `fsync` (periodic `fsync` every `sync_interval_ms`) | confirmed non-claim operations that were not on the disk yet, **without any guaranteed bound** (see [What `balanced` can lose](#what-balanced-can-lose)) |
| `strict` | every mutation: after the `fsync` of the batch containing it (group commit). An answer that writes nothing does not wait ([below](#answers-that-write-nothing-do-not-wait-for-the-disk)) | no confirmed operation |

### AD-4: reservations are durable before they are answered

In `balanced` and `strict`, a reservation is usable only after the synchronisation that covers its record. A shard batch that contains a `Claim` record is therefore committed (group commit) before any response of that batch is released; other `balanced` batches keep the asynchronous append. Consequences:

- a worker never holds a lease/fencing token that a crash can erase;
- `balanced` claim throughput is bounded by the cost of a durable sync (about 3.5–4 ms for `F_FULLFSYNC` on macOS), see [BENCHMARKS.md](BENCHMARKS.md);
- benchmarks of `balanced` taken before commit `ddd32b7` are obsolete (see [BENCHMARK_HISTORY.md](BENCHMARK_HISTORY.md));
- the lease starts when the shard makes the reservation, not when the answer arrives. If the disk stalls for longer than the lease, the claim is answered with a lease that is already over: its ack is refused (`StaleReservation`) and the job is delivered again. Choose leases longer than the worst pause of the disk plus the execution time.

### Answers that write nothing do not wait for the disk

An answer waits for the `fsync` only if its request changed something. In `strict` too, `duplicate: true`, an empty claim, a refusal (`StaleReservation`, `InvalidState`, `NotFound`) and every read come from the memory at once. The memory may hold operations that are not on the disk yet: if the server stops at that moment, what the answer showed can disappear.

One case matters. After a lost connection, a producer sends its push again while the first one is still waiting for the disk: **`duplicate: true` does not prove that the job is durable.** Measured while another `fsync` was in progress: the answer came after about 80 µs, and the job was missing after a crash in 79 rounds out of 80. The window is the `fsync` in progress: a few milliseconds in general, as long as the pause when the disk stalls.

To be certain after `duplicate: true`, push any other job with the same channel and the same partition key: its answer comes after the `fsync` that covers everything the shard wrote before it. The correction is planned ([VALIDATION.md](VALIDATION.md#planned-corrections)).

### Detailed contract

| | `strict` | `balanced` |
|---|---|---|
| Response timing | after the batch `fsync` | claims: after the `fsync`; other operations: after the write to the writer queue, **before** the `fsync` |
| Lost acknowledgement after a process crash (SIGKILL) | none in the campaigns, except the answer `duplicate: true` ([above](#answers-that-write-nothing-do-not-wait-for-the-disk)) | **possible for non-claim operations**: any confirmed operation not yet on disk. Up to 88 % of the acknowledged pushes in the measurements below, all of them absent from the disk |
| Loss window | no confirmed operation loss is expected after a successful `fsync`, subject to what the file system and hardware actually guarantee | the lag of the WAL writer, which depends on the load and on the disk; `sync_interval_ms` is **not** a loss bound |
| Corruption | CRC32 per frame; no corruption or sequence break detected in the campaigns | same |

The `strict` contract relies on operating-system and hardware semantics; see "Limits".

### What `balanced` can lose

`balanced` promises **no bound**. An acknowledged push, ack, nack, cancel or lease extension is lost when the process stops before the WAL writer has written it, or when the machine stops before the `fsync`. What is lost is the lag of the writer. Under a sustained load faster than the disk, this lag grows to hundreds of thousands of records per shard; a crash of the process alone is enough to lose them.

| Situation, 4 shards, small payloads | Acknowledged pushes | Lost |
|---|---|---|
| SIGTERM or SIGKILL after 0.2 to 0.5 s of load, 1 or 4 shards | 36,000 to 1.6 million | 26 to 88 % |
| the same on Linux (x86_64, ext4), 240 stops | 16,000 to 776,000 | 0 to 79 %, median 9 % |
| SIGTERM after 1.5 s of load, 8 producers | 123,000 to 129,000 | 0.4 to 0.6 % |
| SIGKILL, same load, busy disk | 105,000 to 114,000 | 26 to 38 % |
| SIGKILL after 30 s, 500,000 pushes per second requested | 4.7 to 14.9 million | 0.06 to 41 % |
| the same situations in `strict` | 800 to 3.2 million | **0** |

These are observations, on one machine (macOS, shared SSD) unless stated otherwise, **not limits**. `SOLID_MAX_PENDING_WAL_BYTES` limits the memory of the lag (64 MiB per shard by default); a lower value reduces what can be lost, but it has not been qualified as a loss bound.

Use `strict` whenever an acknowledged operation must survive, in particular when a job triggers a payment or another effect that cannot be repeated or forgotten.

### Stopping the server

There is no orderly stop: SIGTERM and SIGINT end the process immediately, like a crash.

- `strict`: nothing that was acknowledged is lost, except a job confirmed only by `duplicate: true` ([above](#answers-that-write-nothing-do-not-wait-for-the-disk)).
- `balanced`: the operations that the writer had not written yet are lost, as shown above. Stop the clients first, then leave the server running until the size of its WAL files stops changing, and stop it.
- In every mode, the jobs being executed are delivered again after the restart, and the clients that were waiting for an answer do not know whether their request was executed.
- **The next start can be refused**, in `balanced` and in `strict`. A signal that ends the process (SIGTERM, SIGKILL, out-of-memory killer, end of a container) can stop a `write` between two memory pages; the last record of the journal is then unfinished, and the engine refuses it ([below](#torn-or-doubtful-wal-tail-decision-q-c10-option-a)). In `strict`, nothing that was confirmed is lost, but **the server stays stopped until an operator applies the procedure**. SIGTERM and SIGKILL do it alike. On Linux: under a heavy load of pushes, after 20 stops out of 180 (4 shards, tmpfs) and 10 out of 480 (1 or 4 shards, ext4); under a mixed load on ext4, after 1 kill out of 2,652 with one shard, 18 out of 2,619 with two and 22 out of 2,610 with four, because each shard has its own journal. On macOS it is rare: 3 stops out of 1,232 under a heavy load of pushes. To avoid it, stop the clients first and wait until the size of the WAL files stops changing. Watch for the exit code 2 and the message `failed to start: shard … storage corruption`: an automatic restart does not repair anything.

**An engine embedded in another program** stops in order with `Server::shutdown`, which the server executable never calls: new connections are refused, the open ones answer `ShuttingDown`, and when the call returns, every acknowledged operation is written and synchronized, in `balanced` too. **But the call can wait forever**: the order to stop is sent once, and it is lost when the mailbox of a shard (`engine.mailbox_capacity`) is full at that moment. Under a load that fills the mailboxes: 10 stops out of 15 with 4 places, 9 out of 34 with 64; with the default 4,096 places and 12,800 requests in flight, 5 out of 8 in `balanced`, 5 out of 55 in `strict`, none out of 55 in `memory`. Make the clients stop sending and receive their answers first, then call it: 280 stops out of 280 ended.

Both corrections are planned ([VALIDATION.md](VALIDATION.md#planned-corrections)).

## Persistence architecture

- **Shards**: each shard owns its state, its thread (`shard-N`) and its WAL (`<data_dir>/shard-N/`). It applies commands in memory and journals the mutations.
- **WAL writer** (`balanced`, `strict`): one thread per shard receives record batches, writes them sequentially (frame = 32-byte header + payload + 4-byte CRC32) and synchronises. In `strict`, responses travel with the batch and are released after the `fsync`.
- **Snapshots**: every `snapshot_every_records` records the shard encodes its state; the writer publishes it atomically (`.tmp` file, `sync_all`, `rename`, directory sync) and then removes the WAL segments that became useless.
- **Recovery** (`recover_shard`), in this order:
  1. loads the most recent valid snapshot (a corrupted snapshot is tolerated only if the remaining WAL covers the required history);
  2. replays the WAL after the snapshot sequence;
  3. **refuses to start** on any doubtful tail or anomaly (see below); nothing has been written or removed at this point;
  4. durably records the new incarnation, then removes the `.tmp` files (interrupted snapshots, never visible);
  5. durably invalidates the reservations (leases) of the previous incarnation before any answer: a job reserved before the crash becomes available again (at-least-once delivery). This synchronisation also covers the records that the previous process had written without synchronising them, **except with the experimental rotation by size** ([planned correction](VALIDATION.md#planned-corrections)).

Create the data directory **before** the first start, on the final file system: the engine synchronises everything it creates inside, but not the entry of the data directory in its parent.

### Torn or doubtful WAL tail (decision Q-C10, option A)

SolidEngine does **not** repair a doubtful WAL tail automatically. An incomplete record, a short record header, a wrong CRC (including on the last record) or a truncated segment header makes recovery fail with an explicit `Corrupt` error: startup is refused and the WAL is left byte for byte intact so that the operator can inspect it. The reason is that a torn tail and a corrupted tail that hides a confirmed record cannot be told apart safely. Other anomalies (sequence gap, corrupted older segment, invalid snapshot with no alternative) are also `Corrupt`.

Test: `doubtful_tail_is_refused_and_bytes_are_preserved` in `crates/solid-engine-storage/src/tests.rs`.

**What the operator does when a start is refused.** Such a tail happens in normal use: after a power cut, after a full disk, and when a signal ends the process while it writes ([Stopping the server](#stopping-the-server)). The message names the shard, the segment and the offset:

```text
failed to start: shard 0: storage corruption: wal-00000000000000000001.log: incomplete record at offset 287508 (need 164, have 90), repair not proven safe
```

1. Stop whatever restarts the server in a loop, and **copy the whole data directory** before touching it.
2. Find the cause: process ended by a signal (a size of the segment that is a multiple of 4,096 bytes is the usual sign), power cut, full disk, or errors of the disk in the kernel log. If the disk reported errors, replace it and restore a copy instead of repairing.
3. Cut the segment only if it is the **last** one of the shard and the damage reaches the end of the file: `truncate -s 287508 <data_dir>/shard-0/wal-00000000000000000001.log` (the offset of the message). In `strict`, a record cut by a signal or by a power cut had not been confirmed. In `balanced`, the operations after the offset are lost, as after any crash.
4. A wrong checksum or an implausible length at the end of the last segment can come from a power cut (the file system kept the size but not the content), from a signal on macOS (the size of the file is a multiple of 16,384 bytes and its last page holds only zeros), **or** hide a confirmed record. Nothing in the file separates these cases with certainty: compare with what the clients know before cutting.
5. Never cut an older segment, never edit a snapshot, and never remove or rewrite `INCARNATION` ([INCARNATION.md](INCARNATION.md)): restore a copy.
6. Start again. The line `shard 0 recovered … (last sequence N, replayed M)` gives the last operation kept. Several shards can be damaged at the same time: the next start then names the next one.

**What is not detected.** If a disk that does not honour `fsync` gives back a journal cut exactly between two records, the engine sees an older but valid journal: it starts normally and nothing reports the missing operations. The same happens when a segment has disappeared (deleted, forgotten in a copy) while the last segment is still empty, just after a rotation; with a record in the last segment, the gap is refused. Always copy the directory of a shard as a whole.

The channel registry has its own rule: an incomplete body at the end of the file is a never-confirmed tail (publication follows the sync), whereas a complete record or header with an invalid CRC is refused as corruption.

> The earlier fault campaign B1 (below) was run before this decision and described a tail truncation by recovery. Its figures are kept as history. The test `c2_b1_partial_wal` now checks the present rule on a full disk: the start is refused, the bytes stay intact, and the procedure above gives back every confirmed operation.

## Unknown result after a persistence error

When a WAL write or `fsync` fails, the shard enters **fail-stop**: every command it receives afterwards is refused with `Internal`, it no longer expires leases nor mutates its state, until restart. An `Internal` response caused by a persistence failure must be read as an **unknown result**, not as a cancellation. The operation may:

- not have been journaled;
- have been partially written without forming a valid record;
- have been fully journaled and reappear after restart although the client received an error.

To settle an unknown result, the client replays the operation idempotently (same `job_id`, same channel and partition key, see [PROTOCOL.md](PROTOCOL.md)) or checks the state (`GetJob`) **after the restart of the server**: everything the restarted server shows is on the disk, because its start synchronises what it has read. Before the restart, `GetJob` proves nothing: reads are answered from memory, so the first one after the failure can still show the refused operation as done (`Ready` for a refused push), and the following ones answer `Internal`. A failed shard does not publish a snapshot containing unjournaled mutations (tests B1/B2). Other possible causes of `Internal` do not carry this guarantee.

**When one shard has failed and the others work.** Push, claim, ack, nack and lease extension continue on the healthy shards. `GetJob`, `CancelJob` and `GetQueueStats` ask every shard, because the engine cannot know where a job is: they answer `Internal` for **every** job until the restart, and change nothing. This is deliberate: an incomplete search must not answer "not found". After the restart, every confirmed job is back (test `c1c_w3f_shard_unavailable`).

**After a failed `fsync`, restart the machine, not only the engine** (or unmount and mount the file system again). The kernel can keep in its page cache records that never reached the disk: a server restarted on the same machine would read them, confirm them, and lose them at the next power cut. Check the disk first.

In `balanced`, non-claim ACKs precede the write: acknowledged operations can be lost if the writer fails late, and pushes can still be accepted between the writer failure and its detection (late-detection window). Experimental measurements (B2 tests, delayed writer with 60 KB payloads): 18 to 60 acknowledged jobs lost, 1 to 19 pushes accepted after injection. These are not upper bounds.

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
4. For each shard, find the last incarnation of the lost server in its log (`shard 0: incarnation 7 établie durablement`). Start and stop the restored server, without any client, until it prints a **greater** incarnation for every shard: each start adds one. Old reservations are then refused for good. If the old log is lost, count the starts since the copy and add a wide margin; if that is impossible, no worker that ran before the restore may ever come back.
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
