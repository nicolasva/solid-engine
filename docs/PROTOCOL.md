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

This document covers `AUTH` (11), the batch requests (12, 13, 17) and Hyperlane (14, 15, 16). See `crates/solid-engine-protocol/src` for the rest.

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

A duplicate answers `duplicate`. In strict mode, a duplicate waits for the durability of the original; a duplicate of an original whose persistence failed is reported as an **unknown result**, not as success.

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

- **Fusion** (experimental, Linux, disabled by default): `SOLID_ENGINE_REACTORS=4 SOLID_ENGINE_REACTOR_DIRECT=1`. The reactor owns its shard and serves subscriptions locally; the other shards are queried through asynchronous reservation. No demonstrated gain over the threaded path, which remains the default.
- `SOLID_ENGINE_REACTOR_PIN=1` pins the reactors to cores (not measured).
- `SOLID_ENGINE_HYPER_FANOUT` reserves on all shards in parallel (no demonstrated gain; any value enables it).

See [CONFIGURATION.md](CONFIGURATION.md) for all environment variables.
