# Protocol: batches and Hyperlane

Frame header: magic `SENG`, version 1, `HEADER_LEN` = 20 bytes (`crates/solid-engine-protocol/src/codec.rs`). Responses carry the request type with the `RESPONSE_BIT` (0x80); errors use type `0xFF`.

## Message types

Request types defined in `crates/solid-engine-protocol/src/lib.rs`:

| Type | Name | Type | Name |
|---|---|---|---|
| 1 | `PING` | 16 | `DISPATCH` |
| 2 | `PUSH_JOB` | 17 | `PUSH_BATCH` |
| 3 | `CLAIM_NEXT_JOB` | 18 | `GET_CAPABILITIES` |
| 4 | `ACK_JOB` | 19 | `RESOLVE_CHANNEL` |
| 5 | `NACK_JOB` | 20 | `CREATE_CHANNEL` |
| 6 | `EXTEND_LEASE` | 21 | `PUSH_JOB_EXACT` |
| 7 | `GET_JOB` | 22 | `PUSH_BATCH_EXACT` |
| 8 | `CANCEL_JOB` | 23 | `CLAIM_NEXT_JOB_EXACT` |
| 9 | `WAIT_FOR_JOB` | 24 | `CLAIM_BATCH_EXACT` |
| 10 | `GET_QUEUE_STATS` | 25 | `GET_JOB_EXACT` |
| 11 | `AUTH` | 26 | `CANCEL_JOB_EXACT` |
| 12 | `CLAIM_BATCH` | 27 | `GET_QUEUE_STATS_EXACT` |
| 13 | `ACK_BATCH` | 28 | `BIND_EXACT_INSTANCE` |
| 14 | `SUBSCRIBE` | 29 | `SUBSCRIBE_EXACT` |
| 15 | `CREDIT` | | |

This document covers the errors, `AUTH` (11), the batch requests (12, 13, 17) and Hyperlane (14, 15, 16). See `crates/solid-engine-protocol/src` for the rest.

## Errors: was the request executed?

An error answer (type `0xFF`) carries a code and a message. **Every code except `Internal` means that this request changed nothing.** In `PushBatch` and `AckBatch` the rule applies to each job, which has its own result.

| Code | Name | When | What the client does |
|---|---|---|---|
| 1 | `BadRequest` | unreadable or unknown request, batch too large; `job_id` already used by another channel (`id_conflict:`), present in several shards (`ambiguous:`) or replaced meanwhile (`identity_changed:`) | corrects the request |
| 2 | `NotFound` | unknown job or channel, or finished job purged after its retention | – |
| 3 | `StaleReservation` | the lease is over, the job was claimed again or is finished, or the server restarted | abandons this execution: the job may belong to another worker |
| 4 | `InvalidState` | the state of the job forbids the operation, for example the cancellation of a claimed job | reads the state |
| 5 | `Overloaded` | a limit is reached (below) | sends the same request again later, with a growing delay |
| 6 | `PayloadTooLarge` | payload above `limits.max_payload_bytes`, or job that does not fit in the answer to a claim | – |
| 7 | `Internal` | **unknown result** (below) | settles the result before going on |
| 8 | `ShuttingDown` | the engine is stopping (engine embedded in another program) | sends the request to the restarted engine |
| 9 | `Unauthorized` | `AUTH` missing or wrong; the connection is closed | authenticates first |

### `Overloaded`: not executed, can be sent again

| Message | Cause | How long |
|---|---|---|
| `shard mailbox is full` | more than `engine.mailbox_capacity` requests wait in the shard | milliseconds |
| `shard busy: not admitted` | claim: the shard has been working on the same batch for more than 100 ms (a pause of the disk, for example) | until the end of the pause |
| `shard job limit reached` | push: `limits.max_jobs_per_shard` is reached; **finished jobs count until their purge** | until jobs are finished and purged: raise the limit, shorten the retention or slow the producers down |
| `wal_capacity_exhausted` | push: limit of `SOLID_ENGINE_WAL_CAPACITY_BYTES` (experimental) | until a snapshot frees the journal |
| `too many blocked waits …`, `cannot spawn wait thread`, `cannot start thread collector` | requests with `wait_ms`: 32 at the same time per connection, 1,024 in total. **The place of a finished wait is given back a little later**: when the machine pauses for a few milliseconds, even a client that sends its claims one after the other can meet the limit. In reactor mode, `GetJob`, `CancelJob`, `GetQueueStats` and the other rare requests use the same places | milliseconds |
| `sweep_incomplete: a shard did not answer` | `GetJob`, `CancelJob`: no answer from one shard within 5 s; nothing was cancelled | until the shard answers |
| channel quota or identifier space exhausted | `CREATE_CHANNEL` | permanent |

A claim answers `Overloaded` only if it obtained no job at all; it never means "no job is ready".

### `Internal`: unknown result

The request may have been executed: a write or an `fsync` failed, or the answer was lost inside the server. **A connection that closes before the answer has the same meaning** for every request in flight. To settle the result:

- `PushJob`: send it again with the same `job_id`, channel and partition key. The job exists once, whatever the answer. `duplicate: true` means that the engine knows the first one, **not yet that it is on the disk**, in `strict` too: see [DURABILITY.md](DURABILITY.md#answers-that-write-nothing-do-not-wait-for-the-disk).
- `AckJob`, `NackJob`: send it again. `StaleReservation` then does not tell whether the first one was executed; `GetJob` does (`Completed`, `Dead`, or not), with the same reserve.
- claim: a job that was reserved without reaching the client comes back when its lease ends.

When a persistence error stopped a shard, **every** request to that shard answers `Internal` until the server is restarted, and so do `GetJob`, `CancelJob` and `GetQueueStats` for all the jobs of the server. See [DURABILITY.md](DURABILITY.md#unknown-result-after-a-persistence-error).

Delivery is at least once in every mode. The engine never guarantees that an effect outside it (a payment, an e-mail) happens exactly once.

## Batch requests

Three requests avoid one round trip per job (types 12, 13 and 17; a compatible addition: an old server answers `BadRequest`):

- `ClaimBatch { channel_id, lease_ms, max, wait_ms }` → `ClaimBatch(Vec<ClaimedJob>)`: reserves up to `max` jobs (server cap: 1024). Only the first may wait `wait_ms`; the following ones only take what is already ready. An empty response means "nothing ready".
- `AckBatch(Vec<Reservation>)` → `AckBatch(Vec<Option<EngineError>>)`: one result per reservation, in order. Each ACK is checked separately (`job_id`, `reservation_id`, fencing token): a stale ACK is rejected without preventing the others.
- `PushBatch(Vec<PushRequest>)` → `PushBatch(Vec<Result<PushOutcome, EngineError>>)`: publishes up to 256 jobs (frame limited to 4 MiB; beyond that, `BadRequest` and nothing is published). Jobs are grouped by shard (one command per shard) and the response contains one result per job, in order: an individual error (payload too large, etc.) does not prevent the others. In strict mode, the response is sent only after the WAL fsync of all shards involved.

The jobs of a batch each have their own lease; the caller must extend them (`ExtendLease`) if they wait a long time before being processed.

### `PushBatch` is not atomic: replay semantics

The batch is not atomic across shards. After a failure or a disconnection, replaying the whole `PushBatch` is safe **only if**:

- every job is replayed with the **same `job_id`**, the **same channel** and the **same partition key**, so that it routes to the same shard (`solid_engine_core::shard_for(channel_id, partition_key, shard_count)`); and
- the original is still inside the deduplication window: deduplication is by `job_id` inside the owning shard, and for jobs already completed the window is `jobs.completed_retention_ms` (default 60 000 ms).

A duplicate answers `duplicate: true`. It does not wait for the durability of the original, in `strict` either ([DURABILITY.md](DURABILITY.md#answers-that-write-nothing-do-not-wait-for-the-disk)); a batch that also contains new jobs of the same shard waits for them, and so covers its duplicates. Once the persistence of a shard has failed, a duplicate is an **unknown result** (`Internal`), not a success; the first one after the failure can still be answered from the memory.

Jobs pushed without an explicit `job_id` get a generated id and are **not** deduplicated on replay.

### Publication measurement

Historical in-memory publish-only measurement, macOS (12 logical CPUs, 100,000 jobs, batches of 200, SolidEngine `memory`): publication 390 k jobs/s with 1 producer, 1.17 M with 4, 1.42 M with 8 (versus 88 k with one round trip per job). Publication only, consumption excluded. Indicative, not a guarantee.

## Hyperlane: subscription with credits

The server pushes jobs instead of waiting for a `ClaimBatch` per batch (compatible addition):

- `Subscribe { channel_id, lease_ms, credits }` → `Subscribed`, then `Dispatch(Vec<ClaimedJob>)` frames sent asynchronously with the `request_id` of the `Subscribe`. A connection has only one subscription.
- `Credit { credits }` authorises `credits` more jobs. The server never pushes more jobs than credits; received jobs each have their own lease and fencing token and are acknowledged with `AckBatch` as usual. On disconnection, their leases expire and they are redistributed.
- `Dispatch` frames are bounded to 256 KB; in `balanced` and `strict`, they are sent only after the reservation is durable.
- `AckBatch` is processed without blocking the connection reader: the following frames (for example `Credit`) are read while the shards acknowledge, and responses are matched by `request_id`. The number of pending requests per connection stays bounded (`MAX_IN_FLIGHT = 256`).

The threaded path encodes `Dispatch` frames directly from the shard (`Shard::claim_with`, `DispatchBody`): the payload is copied only once, with no intermediate `Vec<ClaimedJob>`.

## Experimental flags

- **Reactors without fusion** (`SOLID_ENGINE_REACTORS=N` alone): `Subscribe` is refused; use `ClaimBatch`.
- **Fusion** (experimental, Linux, disabled by default): `SOLID_ENGINE_REACTORS=4 SOLID_ENGINE_REACTOR_DIRECT=1`. The reactor owns its shard and serves subscriptions locally; the other shards are queried through asynchronous reservation. No demonstrated gain over the threaded path, which remains the default.
- `SOLID_ENGINE_REACTOR_PIN=1` pins the reactors to cores (not measured).
- `SOLID_ENGINE_HYPER_FANOUT` reserves on all shards in parallel (no demonstrated gain; any value enables it).

See [CONFIGURATION.md](CONFIGURATION.md) for all environment variables.
