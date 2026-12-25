# How to add a worker

A **worker** is any machine with a local OpenAI-compatible model server
(Ollama, LM Studio, vLLM, llama-swap, ...) running `relay-worker`. It dials the
relay **outbound** over `wss://`, so no port forwarding or firewall changes are
needed — NAT and home networks are fine.

This guide targets the public network at **`https://openmytoken.com`**
(worker endpoint `wss://openmytoken.com/worker`). Running your own relay?
Start with [HOW-TO-SETUP-A-SERVER.md](HOW-TO-SETUP-A-SERVER.md) instead —
everything below works the same, pointed at your own URL.

## 1. What you need

1. **A local model server** — anything OpenAI-compatible: Ollama
   (`http://127.0.0.1:11434/v1`), LM Studio (`http://127.0.0.1:1234/v1`),
   vLLM, llama-swap, ...
2. **An OpenMyToken account and an API key** — sign up at
   <https://openmytoken.com>, then log in and open **Keys & usage** → create a
   key. It starts with `relay-…` and is shown exactly once, so copy it. This
   key is the *only* credential the worker needs.
3. **Internet access** to `openmytoken.com`.

## 2. Get the worker binary

Easiest: the download page — <https://openmytoken.com/download>. It lists the
current release for every platform with one click, straight from this website.

You can also download directly:

| Platform | File |
|---|---|
| Windows 10/11 x64 | `https://openmytoken.com/releases/relay-worker-<version>-windows-x86_64.exe` |
| Linux x86_64 | `https://openmytoken.com/releases/relay-worker-<version>-linux-x86_64` |
| macOS Apple Silicon | `https://openmytoken.com/releases/relay-worker-<version>-macos-aarch64` |

Check <https://openmytoken.com/api/worker-release> for the current `<version>`
and the SHA-256 of each file. Verify after downloading:

```powershell
# Windows
certutil -hashfile .\relay-worker-0.8.6-windows-x86_64.exe SHA256
```

```bash
# Linux / macOS (chmod +x the binary first)
sha256sum relay-worker-0.8.6-linux-x86_64
```

Once running, the worker **updates itself** from this same manifest — checked
at startup and hourly, applied only while idle, always SHA-256 verified. You
never need to re-download by hand.

### Build from source instead

The repo is public — `github.com/Dougie777/model-relay`. With Rust 1.89+
(edition 2024):

```bash
git clone https://github.com/Dougie777/model-relay
cd model-relay
cargo build --release --bin relay-worker
# binary: target/release/relay-worker
```

Same flags, same behavior — cross-platform by nature of `cargo`
(build on the platform you run, or `cargo build --target <triple>` to
cross-compile).

## 3. Run it

**Windows (PowerShell):**

```powershell
.\relay-worker.exe `
  --server wss://openmytoken.com/worker `
  --owner yourname `
  --token "relay-YOUR-API-KEY" `
  --backend http://127.0.0.1:11434/v1
```

**Linux / macOS:**

```bash
chmod +x relay-worker
./relay-worker \
  --server wss://openmytoken.com/worker \
  --owner yourname \
  --token "relay-YOUR-API-KEY" \
  --backend http://127.0.0.1:11434/v1
```

- `--owner` is your **account name** on openmytoken.com (the name you signed
  up with — it must match the key's owner).
- `--token` is the **API key** from the dashboard. Owner passwords never work
  here; keys are the only machine credential.
- `--models` is optional: when omitted, models are auto-detected from the
  backend's `/models` endpoint. If the backend is not up yet the worker
  waits and retries, and it checks the list every 5 minutes
  (`RELAY_WORKER_MODEL_REFRESH_SECS`, 0 turns it off), re-registering once
  idle when a model is pulled or swapped.
- The worker also checks every 30 seconds that the backend still answers
  `/models` (`RELAY_WORKER_BACKEND_CHECK_SECS`, 0 turns it off). If it
  misses two checks in a row, say after a GPU or driver hang, the worker
  leaves the relay so no jobs wait on it, and rejoins once the backend
  answers again. The check pauses while a job is running, because a
  backend that serves one request at a time cannot answer it then.

The worker connects outbound, auto-detects your models, and reconnects with
exponential backoff if the network drops. Keep the terminal open for a first
test, then install it as a service so it survives reboots — a systemd unit on
Linux:

```ini
# /etc/systemd/system/openmytoken-worker.service
[Unit]
Description=OpenMyToken worker
After=network-online.target

[Service]
ExecStart=/usr/local/bin/relay-worker --server wss://openmytoken.com/worker \
  --owner yourname --token relay-YOUR-API-KEY \
  --backend http://127.0.0.1:11434/v1
Restart=always
DynamicUser=yes

[Install]
WantedBy=multi-user.target
```

(`sudo systemctl enable --now openmytoken-worker`; on Windows use Task
Scheduler with "run at startup".)

**GPU node with Strata / Qwen4-35B-A3B?** Follow
[STRATA-NODE-SETUP-GUIDE.md](STRATA-NODE-SETUP-GUIDE.md) — SSD-vs-HDD
placement, tuned flags, benchmarking, and a pre-flight checklist.

## 4. Flags

| Flag | Default | Meaning |
|---|---|---|
| `--server` | `ws://127.0.0.1:8395/worker` | Relay URL (`wss://` required except loopback; a root path auto-completes to `/worker`) |
| `--owner` | -- | Your account name (must match the key's owner) |
| `--token` | `$RELAY_OWNER_PASSWORD` | An API key (`relay-…`) — the only machine credential |
| `--backend` | `http://127.0.0.1:11434/v1` | Your local model server's OpenAI-compatible base URL |
| `--models` | auto-detect | Comma-separated model IDs to advertise instead of auto-detecting |
| `--name` | hostname | Friendly machine name on the dashboard |
| `--slots` | `1` | Max simultaneous jobs (1-8) |
| `--context` | auto-detect | Pin a context window as `NAME=SIZE` (e.g. `qwen4=1m` or `my-model=262144`); comma-separate for several. Auto-detection covers llama.cpp/llama-swap and Ollama backends. On Ollama it reads `num_ctx` from the Modelfile, then the loaded model in `ollama ps`, and otherwise assumes Ollama's default of 4096, so pin it if you raised `OLLAMA_CONTEXT_LENGTH` |
| `--no-auto-update` | off | Disable self-update polling (`RELAY_WORKER_AUTOUPDATE=0` also disables it) |
| `--update-interval-minutes` | `60` | Minutes between release-manifest checks (env `RELAY_WORKER_UPDATE_INTERVAL_MINUTES`) |

**Always pin `--models` on multi-model launchers.** Auto-detect reads the
backend's `/v1/models`, which on a multi-model launcher lists *every*
configured model even when only one is loaded — the worker would then
advertise ids the backend won't serve. Pin the canonical pool id(s) you want.

**Advertise the pool's canonical model id**, not your backend's internal id —
two names for the same weights fragment routing. Check what's already pooled
(`GET /v1/models` with your key) before choosing `--models`.

## 5. Context tiers

Workers advertise each model's context window, so API users can demand a
minimum by prefixing a tier token to the API path:

| Path | Served by |
|---|---|
| `/v1/chat/completions` | any connected worker |
| `/256k/v1/chat/completions` | workers with at least 256K (262,144) context |
| `/1m/v1/chat/completions` | workers with at least 1M (1,048,576) context |

Tier tokens combine with `/fast/` and `/slow/` — at most two tokens, any
order (e.g. `/256k/fast/v1/chat/completions`). If no connected worker meets
the floor you get `503 no_worker_sized` — the relay never silently
under-serves. Backends without `/props`/`/api/show` need `--context NAME=SIZE`
or tier routes will 503 for them.

## 6. It's working when...

- The log prints `registered worker <id> as <name>`.
- Your machine shows up on the dashboard (<https://openmytoken.com>) with your
  models and a measured tok/s. An admin can pause/resume it there with one
  click (Paused = connected but excluded from routing).
- End-to-end test — with the same API key:

```bash
curl https://openmytoken.com/v1/chat/completions \
  -H "Authorization: Bearer relay-…" \
  -H 'Content-Type: application/json' \
  -d '{"model":"<your model id>","messages":[{"role":"user","content":"pong?"}]}'
```

Reasoning engines (Qwen3-class etc.) need `max_tokens` of at least ~512 or
they return empty content while "thinking" — use 2048 for smoke tests, or
pass `"chat_template_kwargs":{"enable_thinking":false}` for quick replies.

## Going deeper

- Self-update mechanics, rollback, and how the relay publishes releases:
  [ADVANCED.md](ADVANCED.md) in the repo (or <https://openmytoken.com/README.md>
  and its links).
- Let an AI agent set all of this up for you:
  <https://openmytoken.com/docs/AGENT-ONBOARDING.md>.
