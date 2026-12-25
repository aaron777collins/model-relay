# Timeout-reason patch — authored on the OLD 8 GB Mac mini (NOT DEPLOYED)

> **ORIGIN & STATUS (read this first):**
> This branch (`old-mac-mini/timeout-reasons`) was authored by **Neo** on the
> **old, decommissioned 8 GB Mac mini** (Macmini8,1, serial C07XW2HKJYVW) on
> **2026-12-21**, at Doug's direction: *make the changes but DO NOT deploy —
> put them on a clearly-marked branch so the other agents can find and merge
> them.* Nothing here has been built into the live relay or pushed to the
> worker release channel. Verify, review, merge, then deploy from wherever
> the current fleet runs.

## The problem being fixed

Workers with big context windows (256k/1M) kept getting marked **Bad** and
auto-suspended in the OpenMyToken dashboard even though they were healthy.
Evidence gathered live on the app server (relayd journal + status API +
isolation tests, 2026-12-21):

- A **fresh ~60k-token prefill takes ~56.5 s** on a 3060-class worker
  (DougieProArt-Strata) — just under the worker's old 60 s backend read
  timeout.
- An **~80k-token prefill exceeds every budget** → relay 504 at its 300 s cap.
- `worker DougieProArt-Strata` was "suspended as bad" **12 times on
  2026-12-20** (worker_error strikes, 3-strike suspension ladder).
- Owner's own small/cached chats work fine (owner-priority routing, ~200 ms),
  which is why "chatting works but the dashboard shows Bad".
- Compounding factor (not addressed by this patch): the laptop's own
  pause-watcher (SSH `pausectl` bridge) can pause the worker **mid-job**,
  killing in-flight jobs.

Root cause: the worker's hardcoded 60 s read timeout kills healthy long
prefills, the Error frame it sends back carries **no reason**, and the relay's
strike counter counts every failure identically — so "job too big for the
time budget" punishes the machine's reputation the same as "machine broken".

## The design (Doug's rule)

**"Include the reason, then you can go more than one minute if you're not in
some error and it's just a long query — with the 5-minute maximum still in
place as an overall cap."**

- Fast-fail for dead backends stays (10 s connect timeout).
- A healthy-but-long query may run up to the relay's existing 300 s overall
  cap instead of being killed at 60 s.
- The worker reports **why** a job failed; a single `timeout` reason
  (budget expiry, maybe a long query) does not count as a strike. Broken
  backends (`connect`, `stall`) still strike exactly as before.
- Update (Dec 24 2026): two `timeout`s in a row, with no real answer in
  between, are how a wedged backend looks (no bytes for 300s each time).
  The second one strikes for both, each later one strikes too, so three in
  a row suspend the worker. Any real answer ends the run. The dashboard
  shows the run as `timeouts` in `/api/status`.

## What changed (file by file)

- `src/protocol.rs` — `WorkerFrame::Error` gains an optional `reason`
  (`"timeout" | "connect" | "stall"`). `#[serde(default)]` so **old workers
  that omit it still parse** (absent = unknown = strikes as before; the
  change is wire-compatible both directions).
- `src/bin/relay-worker.rs` —
  - backend read timeout 60 s → **300 s** (matches the relay's JOB budget);
  - the three `Error` send-sites now classify the failure:
    request-send failure → `connect` (or `timeout` if `e.is_timeout()`),
    stream/text read failure → `stall` (or `timeout`).
- `src/scheduling.rs` — `TerminalKind::Error { budget: bool }`;
  `budget: true` (worker said `timeout`) logs an info line and does **not**
  strike; everything else strikes as before. `reason == None` from old
  workers maps to `budget: false` (unchanged behavior).
- `Cargo.toml` — version 0.8.1 → **0.8.2** so the dashboard can distinguish
  updated workers/relay.

Not changed (deliberately): the relay's 300 s per-request cap, the
suspension ladder, owner-priority routing, and the pause-bridge.

## Deploy procedure (recovered from the app server's sudo logs — "Data's" method)

On the app server (`clawd@`, sudo available; relay = systemd `model-relay`,
binary `/opt/llm-cloud/target/release/relayd`, loopback :8395 behind nginx):

1. Build: clone this repo/branch to `/tmp/model-relay-<tag>/` and
   `cargo build --release` (rustc 1.100.1 via linuxbrew works; first build
   downloads deps).
2. Back up: `cp /opt/llm-cloud/target/release/relayd
   /opt/llm-cloud/target/release/relayd.pre-<tag>-$(date +%Y%m%d-%H%M%S).bak`
3. Swap: `cp /tmp/model-relay-<tag>/target/release/relayd
   /opt/llm-cloud/target/release/relayd.new && mv …relayd.new …relayd`
4. `chown llmcloud:llmcloud … && chmod +x …`
5. `systemctl restart model-relay` (or stop/start), then
   `systemctl is-active model-relay` and watch workers re-register in the
   journal.
6. Workers reconnect automatically (~seconds).

## Worker rollout (the part that needs a decision)

The relay-side fix only helps once workers send reasons. Options:

- **Release channel** (`/opt/llm-cloud/releases`, served to workers for
  auto-update at `/api/worker-release`) — this is the admin/developer's
  (Aaron's) publish path; publishing should go through him.
- **Manual swap** on each worker machine — laptops have **no inbound SSH**;
  the ProArt laptop is on MNSi (216.8.162.221) behind NAT. To reach it,
  have it add a reverse tunnel: `ssh -N -R 14022:localhost:22
  clawd@app.collinspainting.ca` — then it's reachable from the server at
  127.0.0.1:14022. (Existing reverse tunnels today: 14010 → laptop LiteLLM.)

## Suggested verification after merge/deploy

1. `cargo test` (routing/priority tests) + `cargo clippy`.
2. Deploy relayd per above; confirm all workers re-register (journal:
   `worker <name> registered (owner …, version 0.8.2)`).
3. Isolation test on a big-context worker: pause the owner's other workers
   via the dashboard toggle API, send a fresh ~60k-token request (expect
   ~56 s, 200 OK, **no strike**), an ~80k-token request (expect 504 at the
   300 s cap, `budget` logged, **still no strike**), then unpause and verify
   the workers list shows `failures: 0` throughout.
4. Kill a backend on purpose (stop Strata) → expect a `connect` strike —
   the Bad machinery still works for genuinely broken machines.

## Open items

- The mid-job pause-kill (pause watcher) still strikes today; a future
  `cancelled` reason could exempt it, same pattern as `timeout`.
- The relay's own `relay_abandoned_no_headers` note (line ~718,
  scheduling.rs) still strikes; consider the same budget-exemption there.
- The size-aware routing idea (route around workers that capped out at N
  tokens) was discussed but intentionally left out of this minimal patch.
