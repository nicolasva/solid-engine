# solid-spsc

Bounded single-producer single-consumer lane used by [SolidEngine](https://github.com/nicolasva/solid-engine) for the experimental reactor-to-shard path (`SOLID_ENGINE_SPSC`).

- `ring`: slot ring, positions modulo `2^pos_bits`, seal bit linearized with publication on the same atomic word, capacity planning (`plan`).
- `producer` / `consumer`: endpoints (`try_push`, `try_pop`, `close_and_drain`, `drain_until` for the D2 causal frontier).
- `wakeup`: `WakeGate`, the producer/consumer wake-up protocol (SeqCst fences, `pending` token).
- `cacheline`: 128-byte isolation of the shared words.

Validation: unit tests (`cargo test -p solid-spsc`, plus `--features test-hooks`), loom model (`RUSTFLAGS="--cfg loom" cargo test --release -p solid-spsc --test loom_spsc`), and the `mut_*` negative-control mutants, never enabled in the engine.
