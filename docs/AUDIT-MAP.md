# Audit map (2026-12-24, main at 6957013)

Working notes for the correctness audit. Not user documentation.

## Layout

Rust 2024 crate `model-relay` 0.8.7 (lib `relay`, bins `relayd` and `relay-worker`) plus a static JS dashboard embedded with `include_str!`. About 25.6k lines. No CI config, no clippy gate.

| Path | Role |
| --- | --- |
| `src/bin/relayd.rs` | Hub entry. Env config, opens all stores, builds `RelayCore` and the axum router |
| `src/bin/relay-worker.rs` | Worker. Dials hub over WSS, proxies jobs to a local OpenAI-style backend, self-updates |
| `src/app.rs`, `src/app/api.rs` | Router, auth, `/v1/chat/completions`, `/v1/models`, `/healthz` |
| `src/app/worker.rs` | `/worker` WebSocket handler (register, ping loop, frame routing) |
| `src/app/dashboard.rs` | Login, signup, keys, owner status JSON, pause/reset/cooldown controls |
| `src/app/release.rs`, `src/releases.rs`, `src/autoupdate.rs` | Worker release manifest and download; worker self-update |
| `src/scheduling.rs` (5.6k lines, about 3.7k code) | The core: sessions, leases, worker state, reserve, preempt, failover, strikes and suspension, speed and cache stats |
| `src/protocol.rs` | Wire frames (`ServerFrame`, `WorkerFrame`), limits, route-token parsing |
| `src/routing.rs` | Worker ranking helpers |
| `src/ledger.rs`, `exchange.rs`, `availability.rs`, `abuse.rs` | Credit, exchange, availability score, abuse monitor |
| `src/owners.rs`, `keys.rs`, `usage.rs`, `comms.rs`, `mail.rs`, `images.rs` | Owners and sessions, API keys, usage stats, request capture log, SMTP, image downscaling |
| `static/index.html`, `relay.js` (1.8k), `relay.css`, `chat.html`, `downloads.html`, `reset.html` | Dashboard and pages |

## Request path

1. Client POSTs `/v1/chat/completions` (also `/fast`, `/slow`, `/{ctx}/...` tier prefixes). `chat_completions` in `app/api.rs` authenticates (API key, session cookie, or api token), reads up to 16 MiB, downscales inline images, derives the cache key (hash of first non-system message), detects vision, handles `X-Relay-Worker` pinning, applies the contribution gate.
2. Builds a `Session` and calls `RelayCore::reserve` (waits up to `WAIT` 20s, may preempt guest work for owners). It picks a worker by model, context, vision, speed preference, cache affinity, owner affinity, strikes and suspension, and returns a `Lease`.
3. `dispatch` sends `ServerFrame::Job{id, body}` over the worker's channel. `app/worker.rs` writes it to the WebSocket.
4. The worker POSTs to its backend `/chat/completions` and sends `Headers{status, content_type}`, `Chunk{base64}`, `Stats`, then `End`, or `Error{reason}` (`timeout`, `connect`, `stall`).
5. `RelayCore::route` handles frames. `Headers` is stashed (headers-hold) until the first valid `Chunk`, so failover stays possible during prefill. Chunks are forwarded to the client through `Downstream` and `downstream_stream`. `route_terminal` runs on End, Error and Cancelled: strikes, success, failover, outcome, `drop_lease`.
6. `decision_response` turns `Headers` into the HTTP status and streams the body. `LeaseGuard` abandons the lease on client disconnect.

## Health and scheduling

- `note_failure`: strike per worker `Error` frame. 3 strikes (`BAD_STRIKES`) suspend 300s, then x3 up to 3600s. Auto-pause after N suspension rounds. `note_success` clears strikes and suspension.
- Failover: an `Error` frame, bad chunk, or 315s reap (`LEASE_REAP`) before any client byte reissues the session on another worker (`RELAY_FAILOVER_ATTEMPTS`, default 2, `failover_eligible`). Pinned jobs fail in place.
- Background tasks: `reap_task` (15s), `availability_task` (15s), comms saver (60s), per-worker benchmark (90s) and vision probes (60s), worker ping loop (25s ping, 75s stall).
- Persistence: JSON files under `data/` (owners, keys, usage, ledger, exchange, availability, abuse, comms), written atomically by temp file plus rename. Releases come from `data/releases`.

## Leads found while mapping (not yet verified or fixed)

1. **Known live bug, root cause located.** `relay-worker` `proxy_job` (`src/bin/relay-worker.rs:487-495`) sends `Headers` with the backend's status, streams the body, then sends `End` even when the status is 4xx or 5xx. `route_terminal` (`src/scheduling.rs:~3000`) computes `succeeded = End && has_headers` with no status check, calls `note_success`, and never strikes the worker. A backend answering HTTP 400 `cudaMemGetInfo: out of memory` therefore looks healthy forever. The Headers handler only clamps the status and stashes it. No failover happens either, since failover is only for `Error` frames.
2. No response header names the serving worker. `decision_response` (`src/app/api.rs`) only sets Content-Type. The `Activity` record has `worker` but the client never sees it.
3. `RelayCore::status()` is called twice per chat request in `chat_completions` (pin check and own-capacity check) just to scan the worker list. It builds the full dashboard JSON each time. Performance candidate.
4. `lock()` swallows mutex poisoning via `into_inner`. Fine for liveness, worth noting.
5. `src/app.rs` serves static assets as `.to_vec()` copies of `&'static [u8]` per request (images, video). Minor.

## Commands

```sh
cd /Users/aaron/repos/model-relay
cargo build --all-targets
cargo test --no-fail-fast          # everything incl. tests/relay_e2e.rs
cargo test --test relay_e2e        # e2e only
cargo clippy --all-targets
node --check static/relay.js       # dashboard syntax check
```

Release build uses `lto = true`; a `.cargo/config.toml` points linux-gnu cross builds at zig. Tests use temp files and bind `127.0.0.1:0`, so they need no setup. `rustc 1.100.1`, `cargo 1.100.1`.

## Baseline (clean checkout of main, 3 consecutive full runs)

Build: `cargo build --all-targets` succeeds in 21s (cold deps incl.), 1 warning.

| Target | Tests | Result |
| --- | --- | --- |
| lib unit tests | 234 | pass |
| relay-worker unit tests | 5 | pass |
| relayd unit tests | 0 | n/a |
| tests/keys_usage.rs | 4 | pass |
| tests/owners.rs | 8 | pass |
| tests/relay_e2e.rs | 41 | pass |
| tests/routing.rs | 3 | pass |
| doc-tests | 0 | n/a |
| **Total** | **295** | **295 pass, 0 fail, 0 ignored** |

- Flakiness: 0 of 3 runs failed. Identical counts each run. Wall time 18.9s, 17.2s, 16.8s (lib about 6.7s, e2e about 8.4s, owners 1.5s).
- `cargo clippy --all-targets`: exit 0, about 21 distinct warnings (lib 14, relay_e2e 3, relay-worker 1, the rest are test-only). Groups:
  - `rustls::crypto::ring::default_provider` deprecated (`relay-worker.rs:164`, also a compiler warning).
  - too_many_arguments: `scheduling.rs:338` (11), `comms.rs:376`, `dashboard.rs:1113`, `relay_e2e.rs:153`.
  - MutexGuard held across await: `scheduling.rs` tests at 5011, 5047, 5082 and `relay_e2e.rs:2729` (env-lock in tests, can serialize or deadlock if misused).
  - Style: `abuse.rs:170` missing Default, `dashboard.rs:838,889,1098`, `availability.rs:208,428,526`, `comms.rs:173`, `protocol.rs:160` doc indent, `scheduling.rs:3438,3440,3674`, `relay_e2e.rs:2457`.
- No flaky tests observed in the existing suite, so the main gap is coverage, not stability: no test covers a worker returning non-2xx, the response worker header, or the dashboard JS.
