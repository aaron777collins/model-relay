import argparse
import asyncio
import base64
import getpass
import json
import logging
import os
import socket
from urllib.parse import urlsplit, urlunsplit

import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from .protocol import CHUNK_SIZE, MAX_FRAME, MAX_MODELS, MAX_SLOTS, POOLS, PROTOCOL

LOG = logging.getLogger("model-relay-worker")


def websocket_url(value):
    url = urlsplit(value)
    local = url.hostname in {"localhost", "127.0.0.1", "::1"}
    if url.scheme != "https" and not (url.scheme == "http" and local):
        raise argparse.ArgumentTypeError("use HTTPS for a remote relay")
    if not url.hostname or url.username or url.password or url.query or url.fragment or url.path not in {"", "/"}:
        raise argparse.ArgumentTypeError("give the relay origin, e.g. https://relay.example.com")
    return urlunsplit(("ws" if url.scheme == "http" else "wss", url.netloc, "/worker", "", ""))


def model_mapping(values):
    mapping = {}
    for value in values:
        public, separator, local = value.partition("=")
        local = local if separator else public
        if not public.strip() or not local.strip() or len(public) > 200 or public in mapping:
            raise ValueError("use distinct model names or aliases of the form public=local")
        mapping[public] = local
    return mapping


async def discover(client):
    response = await client.get("models")
    response.raise_for_status()
    models = response.json()["data"]
    return model_mapping([model["id"] for model in models])


async def run_job(ws, client, job_id, body):
    async def send(kind, **fields):
        await ws.send(json.dumps({"type": kind, "id": job_id, **fields}))

    try:
        async with client.stream("POST", "chat/completions", json=body) as response:
            await send("headers", status=response.status_code, content_type=response.headers.get("content-type", ""))
            # Preserve SSE latency. HTTPX's fixed-size chunker would buffer short tokens.
            async for data in response.aiter_bytes():
                for offset in range(0, len(data), CHUNK_SIZE):
                    chunk = base64.b64encode(data[offset:offset + CHUNK_SIZE]).decode("ascii")
                    await send("chunk", data=chunk)
    except (httpx.HTTPError, ValueError) as exc:
        LOG.warning("Local backend request failed (%s)", type(exc).__name__)
        await send("error")
    else:
        await send("end")


async def session(ws, client, args, models):
    await ws.send(json.dumps({"type": "register", "protocol": PROTOCOL, "name": args.name,
                              "pool": args.pool, "slots": args.slots, "models": list(models)}))
    reply = json.loads(await asyncio.wait_for(ws.recv(), 10))
    if reply.get("type") != "registered":
        raise ValueError("registration rejected")
    LOG.info("Connected as %s (%s, %d slots) serving %s", args.name, args.pool, args.slots, ", ".join(models))
    tasks = {}

    def retire(job_id, task):
        if tasks.get(job_id) is task:
            tasks.pop(job_id)
        if not task.cancelled() and task.exception() and not isinstance(task.exception(), WebSocketException):
            LOG.error("Worker task failed: %s", type(task.exception()).__name__)

    draining = set()

    async def cancel(job_id, task):
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await ws.send(json.dumps({"type": "cancelled", "id": job_id}))

    def retire_cancel(task):
        draining.discard(task)
        if not task.cancelled():
            task.exception()

    try:
        async for message in ws:
            frame = json.loads(message)
            job_id = frame["id"]
            if frame["type"] == "cancel":
                task = asyncio.create_task(cancel(job_id, tasks.get(job_id)))
                draining.add(task)
                task.add_done_callback(retire_cancel)
            elif frame["type"] == "job":
                body = frame["body"]
                if job_id in tasks or body.get("model") not in models:
                    await ws.send(json.dumps({"type": "error", "id": job_id}))
                    continue
                body["model"] = models[body["model"]]
                task = asyncio.create_task(run_job(ws, client, job_id, body))
                tasks[job_id] = task
                task.add_done_callback(lambda done, key=job_id: retire(key, done))
    finally:
        pending = [*tasks.values(), *draining]
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


async def run(args, token, explicit_models):
    key = os.getenv("MODEL_BACKEND_API_KEY")
    headers = {"Authorization": f"Bearer {key}"} if key else {}
    delay = 1
    async with httpx.AsyncClient(base_url=args.backend.rstrip("/") + "/", headers=headers,
                                 timeout=httpx.Timeout(300, connect=5), trust_env=False) as client:
        while True:
            try:
                models = explicit_models or await discover(client)
                if not 1 <= len(models) <= MAX_MODELS:
                    raise ValueError(f"provide between 1 and {MAX_MODELS} models")
                async with connect(args.server, additional_headers={"Authorization": f"Bearer {token}"},
                                   max_size=MAX_FRAME, proxy=None) as ws:
                    delay = 1
                    await session(ws, client, args, models)
            except (httpx.HTTPError, OSError, WebSocketException, TimeoutError, ValueError, KeyError) as exc:
                LOG.warning("Connection unavailable (%s). Reconnecting in %ds.", exc, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


def main():
    parser = argparse.ArgumentParser(description="Connect a local OpenAI-compatible model to Model Relay.")
    parser.add_argument("--server", required=True, type=websocket_url, help="Relay HTTPS origin")
    parser.add_argument("--backend", default="http://127.0.0.1:11434/v1", help="Local OpenAI-compatible API base URL")
    parser.add_argument("--pool", choices=POOLS, required=True)
    parser.add_argument("--name", default=socket.gethostname())
    parser.add_argument("--slots", default=1, type=int, choices=range(1, MAX_SLOTS + 1))
    parser.add_argument("--model", action="append", default=[], metavar="PUBLIC[=LOCAL]",
                        help="Advertise a model or alias. Repeat as needed. Defaults to backend discovery.")
    args = parser.parse_args()
    backend = urlsplit(args.backend)
    if backend.scheme not in {"http", "https"} or not backend.hostname or backend.username or backend.password or backend.query or backend.fragment:
        parser.error("--backend must be an API base URL without credentials or a query string")
    if not args.name.strip() or len(args.name) > 80:
        parser.error("--name must be between 1 and 80 characters")
    try:
        models = model_mapping(args.model)
    except ValueError as exc:
        parser.error(str(exc))
    if len(models) > MAX_MODELS:
        parser.error(f"advertise at most {MAX_MODELS} models")
    token = os.getenv("RELAY_WORKER_TOKEN") or getpass.getpass("Worker token: ")
    if not token:
        parser.error("a worker token is required")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    try:
        asyncio.run(run(args, token, models))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
