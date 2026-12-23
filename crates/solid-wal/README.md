# solid-wal

Segmented write-ahead log used by [SolidEngine](https://github.com/nicolasva/solid-engine) for each shard.

- `record` / `checksum`: record framing (little-endian)
  `payload_length u32 | version u8 | record_type u8 | shard_id u16 | seq u64 | job_id u128 | payload | crc32 u32`;
  the CRC32 covers the header and the payload.
- `segment`: `wal-<first_seq>.log` files (`SEWAL` header, then records) and their crash-safe creation (AN-C-WAL-02):
  exclusive temporary file, header, `sync_all`, `hard_link` to the final name (never overwriting), removal of the
  temporary file, directory sync.
- `reader`: strict reading (no doubtful tail is ever repaired) and structural classification of segments that a
  snapshot makes unnecessary.
- `writer` / `group_commit`: the single writer of a shard; a batch of records is encoded and written in one `write`.
- `rotation`: rotation of the active segment at snapshot end (threshold) or before a batch (safety ceiling).
- `sync`: `fsync` of the active segment, directory synchronization and its proof clock (`DirSyncClock`, checked by
  a `loom` model: `RUSTFLAGS="--cfg loom" cargo test --release -p solid-wal --test loom_dirsync`).
- `fault` / `trace`: validation hooks and phase diagnostics.

Payload encoding, snapshots and the recovery policy belong to the caller.

Features (validation only, never in production): `io-fault-injection`, `fs-fault-injection`, `levelc-fault`.
