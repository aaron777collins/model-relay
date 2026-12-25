# How to set up a server

A **server** (`relayd`) is the hub: a small Rust HTTP/WebSocket service that
accepts OpenAI-compatible chat requests and routes them to connected workers,
owner-first with preemption. One server can exist per pool; the shared one for
this group runs at `https://frogger.collinspainting.ca`.

Future direction: servers will be **peer to peer** -- the plan is for servers
to gossip worker/model/health state so two pools can act as one. Until then,
run one server per pool and point workers at it.

## 1. Build

```bash
cargo build --release        # -> target/release/relayd
```

Rust 1.89+ (edition 2024). Tests: `cargo test` (unit + routing).

## 2. Configure

Copy `.env.example` to `.env` and fill in real secrets. relayd reads `.env`
from the directory it runs in at startup, and a variable already set in the
environment wins over the file. `.env.example` lists every setting; the
required and most important ones:

| Variable | Purpose |
|---|---|
| `RELAY_DASHBOARD_PASSWORD` | **Required.** Dashboard/admin password (min 8 chars). Generate: `openssl rand -base64 24` |
| `RELAY_API_TOKEN` | Optional shared guest bearer token. Blank disables guest access. |
| `RELAY_OWNERS_FILE` | Owner registry (default `data/owners.json`) |
| `RELAY_KEYS_FILE` | API key registry (default `data/keys.json`) |
| `RELAY_USAGE_FILE` | Per-key token usage stats (default `data/usage.json`) |
| `RELAY_WORKER_STATE_FILE` | Each worker's pause, strikes and suspension, kept across reconnects and restarts (default `data/worker-state.json`) |
| `RELAY_BIND` | Bind address (default `127.0.0.1:8395` -- keep loopback, proxy TLS) |
| `RELAY_COOLDOWN_MINUTES` | Cache-affinity cooldown: a worker that served a request keeps its slot N minutes so follow-ups land on the warm machine (default 10; 0 disables) |
| `RUST_LOG` | Log filter (default `info,relay=debug`) |
| `RELAY_PUBLIC_URL` | This hub's public address, used in emailed links and in agent sign-up instructions (default `https://openmytoken.com`). **Set it on a self-hosted hub**, or its links point at the wrong server. |
| `RELAY_SMTP_USER`, `RELAY_SMTP_PASSWORD` | SMTP login for verification and password-reset emails. Leave either blank to turn mail off; signup still works, the links just are not sent. |
| `RELAY_SMTP_HOST`, `RELAY_SMTP_PORT` | SMTP server (default `smtp.resend.com` and `587`). Port 465 uses implicit TLS; any other port must offer STARTTLS. |
| `RELAY_MAIL_FROM` | Sender address (default `noreply@openmytoken.com`). A bad address, host or port is logged at startup and mail stays off. |

Never commit `.env` or the `data/` files -- `.gitignore` covers both.

## 3. Run as a service (systemd)

`deploy/model-relay.service` runs `relayd` as a dedicated unprivileged user
(`llmcloud`, no login shell, no sudo) with sandboxing (`ProtectSystem`,
`PrivateTmp`, `ProtectHome`, ...), reading secrets from the env file:

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin llmcloud
sudo mkdir -p /opt/llm-cloud/{target/release,data}
sudo install -m 755 -o llmcloud -g llmcloud target/release/relayd /opt/llm-cloud/target/release/relayd
sudo cp .env.example /opt/llm-cloud/.env   # then fill in real secrets
sudo chown llmcloud:llmcloud /opt/llm-cloud/.env && sudo chmod 600 /opt/llm-cloud/.env
sudo chown -R llmcloud:llmcloud /opt/llm-cloud/data
sudo install -m 644 deploy/model-relay.service /etc/systemd/system/model-relay.service
sudo systemctl daemon-reload && sudo systemctl enable --now model-relay
```

Adjust paths/user to your box. **Bind loopback only** and put nginx or Caddy
in front for TLS and a real domain -- the worker CLI refuses non-TLS `ws://`
except to loopback, and the dashboard is session-cookie based.

Live example (this group's server): binary at `/opt/llm-cloud/target/release/relayd`,
systemd unit `model-relay.service`, nginx proxying `frogger.collinspainting.ca`
to `127.0.0.1:8395`. Rebuilds are done **on the server itself** (cross-compiling
from macOS fails on `openssl-sys`); swap the binary, `systemctl restart
model-relay` -- seconds of downtime, workers reconnect automatically. Keep a
timestamped backup of the previous binary.

Rolling back past the password work-factor change (Dec 23, 600k to 100k
PBKDF2 rounds): accounts that existed before it keep signing in on the older
hub, because their 600k hash stays in `owners.json`. Accounts created, or
whose password was set or reset, on the newer hub carry only a 100k hash, and
an older hub rejects their password until it is reset there.

## 4. Create owners and keys

Open the dashboard, sign in with the dashboard password, and add owners -- or
via the API:

```bash
curl -c cookies -X POST http://127.0.0.1:8395/api/login \
     -H 'Content-Type: application/json' -d '{"password":"<dashboard password>"}'
curl -b cookies -X POST http://127.0.0.1:8395/api/owners \
     -H 'Content-Type: application/json' -d '{"name":"alice","password":"<strong owner password>"}'
```

Owners can be listed, deleted, or have passwords reset
(`DELETE /api/owners/{name}`, `POST /api/owners/{name}/password`).
Owner passwords are stored salted+hashed (`data/owners.json`) -- there is no
server-side recovery; keep a copy somewhere safe or re-issue.

Self-signup: anyone can create their own account (name + password, no email
verification yet) via the dashboard's **Create account** tab or
`POST /api/signup`. Founding operator names (doug, aaron) are reserved and
can only be created by an admin.

API keys: dashboard -> **Keys & usage** -> create a key per owner (up to 8
each). The secret (`relay-...`) is shown exactly once; only its SHA-256 hash
is stored. API keys are the ONLY machine credential: owner passwords log
into the dashboard and never work as API/worker bearer tokens.

## 5. Attach workers, then verify

Point machines at it with [HOW-TO-ADD-A-WORKER.md](HOW-TO-ADD-A-WORKER.md).
Then verify:

```bash
curl https://your-server/healthz                      # {"status":"ok","persistence_ok":true}
curl https://your-server/v1/models -H "Authorization: Bearer ***"
```

and a real chat completion (not just `/v1/models`) -- reasoning engines need
`max_tokens >= 512` or they return empty content.

## 6. Ops notes

- **Pause/resume workers** from the dashboard (click the Online/Paused pill):
  Paused workers stay connected but are excluded from routing.
- **Cache affinity:** after serving a request a worker holds its slot for
  `RELAY_COOLDOWN_MINUTES` so follow-ups stay on the machine with the warm KV
  cache. Availability always wins over cache -- a request is never 503'd
  because of cooldown. Runtime override: `POST /api/settings/cooldown
  {"minutes": N}` (dashboard auth, 0-1440).
- **Restarting relayd resets cooldown state**; workers reconnect on their own.
- The relay stores prompts/responses in memory only for the duration of a
  request; the dashboard shows metadata, never content.
