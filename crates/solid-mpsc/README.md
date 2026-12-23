# solid-mpsc

Bounded multi-producer single-consumer mailbox used by [SolidEngine](https://github.com/nicolasva/solid-engine) for the shards owned by a reactor (direct mode).

- `queue`: shared state under a single lock; `channel(capacity)` creates a mailbox that refuses every item until the consumer opens it.
- `sender`: `push` refuses by value (`Disconnected` when closed, not yet opened or poisoned; `Full` at capacity; closed wins over full).
- `receiver`: single-use `open`, `seal`, `close_and_drain` (exactly once), `take`.
- `wakeup`: 8-byte write on a descriptor (typically an `eventfd`) on each empty to non-empty transition, outside the lock.

The `fault-injection` feature (validation only) adds `Sender::suppress_wakeup`.
