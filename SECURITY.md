# Security

## Reporting a vulnerability

Please do not open a public issue for a security problem. Open a private GitHub security advisory on [nicolasva/solid-engine](https://github.com/nicolasva/solid-engine) (Security tab → "Report a vulnerability") and describe the impact and a way to reproduce it.

## Threat model summary

- The TCP `AUTH` token travels **in clear text**. It is **not a substitute for TLS**: on an untrusted network, put a TLS proxy in front of the TCP port.
- SolidEngine does not encrypt traffic itself.
- The Unix socket is **not** subject to the token; protect it with file permissions (`server.unix_socket_mode`, e.g. `0o600`).
- There is no per-IP rate limiting of attempts.

## TCP authentication

If a token is configured, every **TCP** connection must send `AUTH` (message 11) before any command. A prior command or a wrong token returns `Unauthorized` (code 9), then the connection is closed. A repeated `AUTH` on an already authenticated connection is accepted.

Token source, by priority: the `SOLID_ENGINE_AUTH_TOKEN` environment variable, then `server.auth_token_file` (first line), then `server.auth_token`. There is no default token; an empty token is refused at startup. Without a token, behaviour is unchanged. Valid in classic, reactor and Zero-Dispatch modes (`crates/solid-engine-server/tests/auth.rs`, 16 suites green in the three modes).

The Unix socket is not subject to the token: protect it with its permissions (`server.unix_socket_mode`, e.g. `0o600`).

### Known limits

- The comparison is constant-time, but the token length may leak.
- No per-IP attempt limiting, no dedicated delay for unauthenticated connections (closed at the first failure or the first non-AUTH command).
- The token travels in clear text: **this is not a substitute for TLS**; on an untrusted network, use a TLS proxy.
- Measured cost (Docker Desktop, Zero-Dispatch, 4 shards, Memory, 8×8, 50 k jobs/s, 300 k jobs, 3 interleaved passes): CPU/job 26.7–29.7 µs without AUTH versus 27.0–28.8 µs with AUTH (overlapping ranges, no measurable difference); p99 3.4–3.6 ms in both cases. Short connections: the accept loop used to sleep `ACCEPT_POLL` = 20 ms, delaying the first request of any new connection by ≈ 21 ms (connect 38–40 µs, AUTH 20.6–21.0 ms, with or without AUTH). It now waits with `poll()` (immediate wake-up, shutdown check every 20 ms): medians of 200, classic / Reactor / direct, connect 12–13 µs, AUTH 50–84 µs, Ping 49–92 µs. Saturation with AUTH was not measured.
- A valid `AUTH` and commands sent in the same packet are processed in order; a command before a valid AUTH is never executed (test in `crates/solid-engine-server/tests/auth.rs`).

## TLS through an HAProxy proxy

SolidEngine does not encrypt by itself: on an untrusted network, place a TLS proxy in front of the TCP port. That port must remain reachable only by the proxy (localhost or private interface; do not expose the clear-text port). The `AUTH` token does not protect against network eavesdropping without TLS.

Measurement (Docker Desktop, Zero-Dispatch, 4 shards, Memory, 8×8, 50 k jobs/s, 300 k jobs, AUTH enabled, 3 interleaved passes, HAProxy 2.6, self-signed RSA 2048 certificate, `nbthread 1`). The bench, in clear text, goes through a second HAProxy on the client side (CPU 0-5) that opens the TLS connection; the server HAProxy is pinned to CPU 6-7 like the engine. Enabled with `BENCH_TLS=1`.

| | Without TLS | With TLS |
|---|---|---|
| Throughput | 49,959–49,968 jobs/s | 49,960–49,977 jobs/s |
| p50 | 152–173 µs | 741–747 µs |
| p99 | 3.54–3.62 ms | 3.70–3.86 ms |
| Engine CPU / job | 22.3–24.3 µs | 15.6–16.4 µs |
| Server HAProxy CPU / job | — | 12.3–12.5 µs |
| Total server CPU / job | 22.3–24.3 µs | 28.0–28.9 µs |
| First request (AUTH) on a new connection | 53–62 µs | 611–622 µs |

Reading: at 50 k jobs/s the throughput is held; TLS adds ≈ 6 µs of server CPU per job (+ 25 %) and ≈ 0.6 ms of median latency (two proxy hops). The engine uses less CPU behind the proxy (≈ −7 µs/job), presumably because the proxy batches packets (fewer system calls); not verified. The cost of a new connection goes from about 60 µs to 0.6 ms (TLS handshake, measured end to end with both proxies).

Saturation (same configuration, no imposed rate, 400 k jobs, 3 interleaved passes; certificate now verified by the client HAProxy, `verify required` + `verifyhost`):

| | Throughput | p50 | p99 | Engine CPU/job | Server HAProxy CPU/job |
|---|---|---|---|---|---|
| No proxy | 165–217 k jobs/s | 173–287 µs | 1.1–1.35 ms | 9.1–11.6 µs | — |
| HAProxy without TLS | 99–102 k | 579–621 µs | 0.94–0.98 ms | 10.2–10.7 µs | 5.3 µs |
| HAProxy + TLS | 89–99 k | 604–690 µs | 1.04–1.13 ms | 8.9–10.7 µs | 6.5–7.1 µs |

Reading: any proxy (with or without TLS) lowers the ceiling from about 165–217 k to about 100 k jobs/s; TLS adds ≈ 1–2 µs of proxy CPU per job and 0 to −12 % throughput over the plain proxy, within the noise of the passes. **The TLS ceiling is not isolated**: the server proxy (one thread) shares CPU 6-7 with the engine, the client HAProxy and the 8 workers share CPU 0-5, and moving the client HAProxy to 4 threads did not improve throughput (74–91 k). A reliable conclusion on the encryption ceiling requires a native machine with CPUs dedicated to the proxy.

Shutdown test: `shutdown_returns_promptly_with_no_incoming_connection` (< 500 ms with no incoming connection).

Caveats: a client HAProxy is in the measurement loop; self-signed certificate (verified by the client proxy in the saturation campaign, not verified in the first table); no session resumption and no forced TLS 1.3; saturation and short connections at high rate not measured; no comparison with native TLS (rustls).
