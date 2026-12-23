# solid-snapshot

Atomic snapshots of a [SolidEngine](https://github.com/nicolasva/solid-engine) shard.

- `format` / `checksum`: `snap-<seq>.snap` files
  `magic [8] | shard_id u16 | seq u64 | state_len u64 | state | crc32 u32` (little-endian); the CRC32 covers the
  header and the state.
- `writer`: encoding (header and checksum, the state is never copied) and temporary file `snap-<seq>.snap.tmp`.
- `reader`: strict reading (header, checksum, shard and length verified before the state is returned).
- `publication`: publication off the writer thread: temporary file, `sync_all`, atomic `rename`, then directory
  sync stamped by the WAL proof clock (`solid_wal::DirSyncClock`).
- `retention`: which snapshots and WAL segments a durable snapshot makes unnecessary (one or two generations).

The state encoding and the order of removals belong to the caller.

Features (never in production): `fault-injection` (publication boundaries and delay, validation only) and
`diag-publish` (diagnostic publication variants, durability NOT guaranteed).
