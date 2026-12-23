# solid-engine-storage

Per-shard storage of [SolidEngine](https://github.com/nicolasva/solid-engine), a Rust job storage, scheduling and distribution engine (shared-nothing shards, at-least-once delivery, leases and fencing, WAL and snapshots).

- `recovery`: crash recovery of a shard (last valid snapshot, then strict replay of the WAL) and reopening of the WAL.
- `coordinator`: the shard's `Wal`: batches of records, snapshot boundaries, rotation, removal of the covered files.
- `capacity`: bridge between the WAL and the disk-capacity registry (segment events, removal proofs, release bounds).
- `channels`, `meta`, `engine_gen`, `incarnation`: channel registry, format marker, engine marker and incarnation files.

The byte formats belong to [`solid-wal`](../solid-wal) and [`solid-snapshot`](../solid-snapshot); the record and state
encodings to `solid-engine-core`.
