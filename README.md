# Model Relay

Expose a local OpenAI-compatible chat model through a public relay. The worker CLI opens an outbound TLS WebSocket to the relay and calls the model server on the worker's computer. The worker needs Internet access and can stay behind NAT with no inbound port forwarding.

## Connect a worker

Use Python 3.11 or newer. Clone this repo, install the worker, and run it alongside your local model server.

```sh
python -m pip install .
model-relay-worker --server https://test3.aaroncollins.info --pool fast
```

The CLI prompts for the worker token. For unattended use, supply `RELAY_WORKER_TOKEN` in the process environment. The default backend is Ollama at `http://127.0.0.1:11434/v1`. Use `--backend http://127.0.0.1:1234/v1` for a running LM Studio server. For a backend that authenticates API calls, set `MODEL_BACKEND_API_KEY` on the worker. Provide `--name` to label a computer in the dashboard and `--slots` to set its parallel request capacity (default 1).

By default the CLI advertises the IDs from the backend's `/models` endpoint, fetched on each connection. With `--model` you can advertise only named models or map a stable public ID to a different local ID on each worker. For example, you can use `--model assistant=gemma-local-id` on a fast worker and `--model assistant=qwen-local-id` on a slow worker. Only workers that advertise `assistant` are eligible to serve that request. Repeat `--model` for multiple models.

## Call the relay

For `test3.aaroncollins.info` the dashboard is at `/`. Use the dashboard password to see connected workers, capacity, recent requests, and to run a test prompt. Activity records model IDs, worker names, routing, status and duration in memory. The relay does not store prompts or outputs.

| Base URL | Scheduling |
| --- | --- |
| `https://test3.aaroncollins.info/fast/v1` | Uses a free matching fast slot first, then a free matching slow slot. |
| `https://test3.aaroncollins.info/slow/v1` | Uses matching slow slots only. |
| `https://test3.aaroncollins.info/v1` | Same as the fast route. |

Both routes provide `GET /models` and `POST /chat/completions`, including `stream: true` for SSE. Configure OpenAI-compatible clients with the base URL and API token. Requests for a model with no matching connected worker return HTTP 503. If all eligible slots are busy, requests wait up to 20 seconds for capacity. Each dispatched request has a five-minute deadline. If the worker drops an in-flight request, the relay reports an error and the caller can retry.

```sh
curl https://test3.aaroncollins.info/fast/v1/models \
  -H "Authorization: Bearer $RELAY_API_TOKEN"

curl https://test3.aaroncollins.info/fast/v1/chat/completions \
  -H "Authorization: Bearer $RELAY_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"model":"assistant","messages":[{"role":"user","content":"Say hello"}]}'
```

## Deploy

On the host, create a `.env` file in the checkout with three distinct random secrets. The token values can be generated with `python3 -c 'import secrets; print(secrets.token_urlsafe(32))'` once per credential. Restrict `.env` to the account managing the service.

```dotenv
RELAY_API_TOKEN=...
RELAY_WORKER_TOKEN=...
RELAY_DASHBOARD_PASSWORD=...
```

The Compose file uses the external `caddy` Docker network and publishes no host port. With Caddy attached to that network, start the service with `docker compose up -d --build` and configure the site:

```caddyfile
test3.aaroncollins.info {
    reverse_proxy model-relay:8080
}
```

Use a single relay process and replica. Worker connections, request slots, and the dashboard's activity are held in that process. The worker reconnects automatically after a network interruption or deployment. Dashboard cookies require HTTPS.

For the deployment on `dev3`, retrieve the credentials over SSH when you need them:

```sh
ssh dev3 'cat /home/ubuntu/repos/model-relay/.env'
```

To rotate a credential, update `.env`, then run `docker compose up -d --force-recreate` from the deployment directory. Update any workers or clients using the rotated value. Rotating the dashboard password invalidates existing dashboard sessions.

## Verify locally

```sh
python -m pip install '.[server]'
python -m unittest discover -s tests -v
```
