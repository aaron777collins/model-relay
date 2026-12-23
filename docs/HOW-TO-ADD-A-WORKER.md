# How to add a worker

A **worker** is any machine with a local OpenAI-compatible model server
(Ollama, LM Studio, vLLM, llama-swap, ...) running `relay-worker`. It dials the
relay **outbound** over `wss://`, so no port forwarding or firewall changes are
needed -- NAT and home networks are fine.

This server's pool: worker endpoint `wss://frogger.collinspainting.ca/worker`,
dashboard/API at `https://frogger.collinspainting.ca`.
(On the tailnet: `wss://testedfx.tail2253b0.ts.net/relay/worker` -- same service.)

## 1. What you need

1. **A local model server** -- anything OpenAI-compatible: Ollama
   (`http://127.0.0.1:11434/v1`), LM Studio (`http://127.0.0.1:1234/v1`),
   vLLM, llama-swap, ...
2. **Your own owner credentials** (name + password). Ask an existing owner or
   the admin for an owner account -- each person gets their own, because
   priority and preemption are per-owner. Don't share yours.
3. **Internet access** to the relay URL above.

## 2. Get the worker binary

Download from the GitHub releases
(`github.com/Dougie777/model-relay/releases`) and verify the checksum:

| File | Use |
|---|---|
| `relay-worker-windows-x86_64.exe` | Windows 10/11 x64 |
| `relay-worker-linux-x86_64` | Linux x86_64 (glibc 2.35+, e.g. Ubuntu 22.04+); `chmod +x` first |
| `SHA256SUMS.txt` | Verify: `certutil -hashfile <file> SHA256` / `sha256sum -c` |

Prefer building from source? The repo is public -- `cargo build --release`
produces `target/release/relay-worker` (Rust 1.85+, edition 2024).

## 3. Run it

**Windows (PowerShell):**

```powershell
.\relay-worker-windows-x86_64.exe `
  --server wss://frogger.collinspainting.ca/worker `
  --owner yourname `
  --token "YOUR-OWNER-PASSWORD" `
  --backend http://127.0.0.1:11434/v1
```

**Linux / macOS (binary or from source):**

```bash
./relay-worker-linux-x86_64 \
  --server wss://frogger.collinspainting.ca/worker \
  --owner yourname \
  --token "YOUR-OWNER-PASSWORD" \
  --backend http://127.0.0.1:11434/v1
```

The worker connects outbound, auto-detects your models from the backend's
`/models` endpoint, and reconnects with exponential backoff if the network
drops. Keep the terminal open for a first test, then install it as a service
(systemd on Linux, a scheduled task on Windows) so it survives reboots.

## 4. Flags

| Flag | Default | Meaning |
|---|---|---|
| `--server` | `wss://127.0.0.1:8395/worker` | Relay URL (`wss://` required except loopback; a root path auto-completes to `/worker`) |
| `--owner` | -- | Your owner name (must match the token) |
| `--token` | `$RELAY_OWNER_PASSWORD` | An API key (`relay-…`) — the only machine credential. Owner passwords no longer work here. |
| `--backend` | `http://127.0.0.1:11434/v1` | Your local model server's OpenAI-compatible base URL |
| `--models` | auto-detect | Comma-separated model IDs to advertise instead of auto-detecting |
| `--name` | hostname | Friendly machine name on the dashboard |
| `--slots` | `1` | Max simultaneous jobs (1-8) |
| `--context` | auto-detect | Pin a context window as `NAME=SIZE` (e.g. `qwen4=1m` or `my-model=262144`); comma-separate for several. Auto-detection covers llama.cpp/llama-swap and Ollama backends |
| `--no-auto-update` | off | Disable self-update polling (`RELAY_WORKER_AUTOUPDATE=0` also disables it) |
| `--update-interval-minutes` | `60` | Minutes between release-manifest checks (env `RELAY_WORKER_UPDATE_INTERVAL_MINUTES`) |

Once installed, the worker updates itself from the relay's release manifest
(`GET /api/worker-release`) when a newer build is published for its platform —
checked at startup and every 60 minutes, applied only while idle after a
SHA-256 check, keeping the previous binary as `<exe>.prev`. See
[Worker auto-update](../README.md#worker-auto-update) for the operator publish
procedure, rollback, and opt-out.

**Always pin `--models` on multi-model launchers.** Auto-detect reads the
backend's `/v1/models`, which on a multi-model launcher lists *every*
configured model even when only one is loaded -- the worker would then
advertise ids the backend won't serve. Pin the canonical pool id(s) you want.

**Advertise the pool's canonical model id**, not your backend's internal id --
two names for the same weights fragment routing. Check what's already pooled
(`GET /v1/models` with your key) before choosing `--models`. If your backend
only accepts an internal id, put a tiny id-rewriting proxy in front of it and
point `--backend` at that (see the repo's templates).

## 5. Context tiers

Workers advertise each model's context window, so API users can demand a
minimum by prefixing a tier token to the API path:

| Path | Served by |
|---|---|
| `/v1/chat/completions` | any connected worker |
| `/256k/v1/chat/completions` | workers with at least 256K (262,144) context |
| `/1m/v1/chat/completions` | workers with at least 1M (1,048,576) context |

Tier tokens combine with `/fast/` and `/slow/` -- at most two tokens, any
order (e.g. `/256k/fast/v1/chat/completions`). If no connected worker meets
the floor you get `503 no_worker_sized` -- the relay never silently
under-serves. Backends without `/props`/`/api/show` need `--context NAME=SIZE`
or tier routes will 503 for them.

## 6. It's working when...

- The log prints `registered worker <id> as <name>`.
- Your machine shows up on the dashboard (`https://frogger.collinspainting.ca/`)
  with your models and a measured tok/s. An admin can pause/resume it there
  with one click (Paused = connected but excluded from routing).
- End-to-end test -- mint an API key on the dashboard (**Keys & usage**) and:

```bash
curl https://frogger.collinspainting.ca/v1/chat/completions \
  -H "Authorization: Bearer ***" \
  -H 'Content-Type: application/json' \
  -d '{"model":"<your model id>","messages":[{"role":"user","content":"pong?"}]}'
```

Reasoning engines (Qwen3-class etc.) need `max_tokens` of at least ~512 or
they return empty content while "thinking" -- use 2048 for smoke tests, or
pass `"chat_template_kwargs":{"enable_thinking":false}` for quick replies.
