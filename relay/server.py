import asyncio
import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import time
from collections import Counter, deque
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from starlette.datastructures import MutableHeaders
from starlette.requests import ClientDisconnect

from .protocol import CHUNK_SIZE, MAX_MODELS, MAX_REQUEST, MAX_RESPONSE, MAX_SLOTS, POOLS, PROTOCOL

STATIC = Path(__file__).with_name("static")
COOKIE = "__Host-relay_session"
SESSION_SECONDS = 12 * 60 * 60
WAIT_SECONDS = 20
JOB_SECONDS = 300
MAX_WAITING = 128
MAX_WORKERS = 128
MAX_BUFFER = 512 * 1024


def config_secret(name):
    value = os.environ.get(name, "")
    if not re.fullmatch(r"[!-~]{24,256}", value):
        raise RuntimeError(f"Set {name} to a distinct 24–256 character ASCII secret")
    return value


API_TOKEN = config_secret("RELAY_API_TOKEN")
WORKER_TOKEN = config_secret("RELAY_WORKER_TOKEN")
DASHBOARD_PASSWORD = config_secret("RELAY_DASHBOARD_PASSWORD")
if len({API_TOKEN, WORKER_TOKEN, DASHBOARD_PASSWORD}) != 3:
    raise RuntimeError("API, worker and dashboard credentials must be distinct")


class RelayError(Exception):
    def __init__(self, status, code, message):
        self.status = status
        self.code = code
        self.message = message

    def payload(self):
        kind = "server_error" if self.status >= 500 else "invalid_request_error"
        return {"error": {"message": self.message, "type": kind, "code": self.code}}


def equals(candidate, secret):
    return isinstance(candidate, str) and hmac.compare_digest(candidate.encode(), secret.encode())


def authorized(connection, token):
    value = connection.headers.get("authorization", "").split(None, 1)
    return len(value) == 2 and value[0].lower() == "bearer" and equals(value[1], token)


def session_signature(payload):
    return hmac.new(DASHBOARD_PASSWORD.encode(), f"relay-session:{payload}".encode(), hashlib.sha256).hexdigest()


def dashboard_session(request):
    payload, _, signature = request.cookies.get(COOKIE, "").rpartition(".")
    expiry, _, nonce = payload.partition(".")
    return (len(expiry) == 10 and expiry.isascii() and expiry.isdecimal() and len(nonce) == 32
            and int(expiry) > time.time() and equals(signature, session_signature(payload)))


async def read_json(request, limit):
    content = bytearray()
    try:
        async for chunk in request.stream():
            if len(content) + len(chunk) > limit:
                raise RelayError(413, "payload_too_large", "The request body is too large.")
            content.extend(chunk)
        payload = json.loads(content, parse_constant=reject_constant)
        if not isinstance(payload, dict):
            raise ValueError()
        # Reject malformed Unicode and deeply nested or non-finite values before forwarding.
        json.dumps(payload, ensure_ascii=False, allow_nan=False).encode()
        return payload
    except (ValueError, RecursionError) as exc:
        raise RelayError(400, "invalid_json", "Send a valid JSON object.") from exc


def reject_constant(_):
    raise ValueError("Expected finite JSON numbers")


@dataclass(eq=False)
class Worker:
    ws: WebSocket
    name: str
    pool: str
    slots: int
    models: list[str]
    id: str = field(default_factory=lambda: secrets.token_hex(5))
    connected_at: float = field(default_factory=time.time)
    last_assigned: int = 0
    jobs: dict = field(default_factory=dict)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    closing: bool = False

    async def send(self, payload):
        async with self.lock:
            await self.ws.send_json(payload)


@dataclass(eq=False)
class Job:
    worker: Worker
    id: str = field(default_factory=lambda: secrets.token_hex(12))
    inbox: asyncio.Queue = field(default_factory=asyncio.Queue)
    buffered: int = 0
    abandoned: bool = False
    has_headers: bool = False

    async def next_frame(self):
        kind, value = await self.inbox.get()
        if kind == "chunk":
            self.buffered -= len(value)
        if kind == "error":
            raise value
        return kind, value


class Relay:
    def __init__(self):
        self.workers = {}
        self.changed = asyncio.Event()
        self.waiting = 0
        self.turn = 0
        self.counts = Counter()
        self.activity = deque(maxlen=24)
        self.cleanup = set()

    def notify(self):
        self.changed.set()
        self.changed = asyncio.Event()

    async def reserve(self, pool, model):
        deadline = asyncio.get_running_loop().time() + WAIT_SECONDS
        while True:
            eligible = [worker for worker in self.workers.values() if not worker.closing and model in worker.models
                        and (pool == "fast" or worker.pool == "slow")]
            available = [worker for worker in eligible if len(worker.jobs) < worker.slots]
            if available:
                worker = min(available, key=lambda item: (item.pool != pool, len(item.jobs) / item.slots,
                                                          item.last_assigned))
                self.turn += 1
                worker.last_assigned = self.turn
                job = Job(worker)
                worker.jobs[job.id] = job
                return job
            if not eligible:
                raise RelayError(503, "no_worker", f"No connected {pool} route worker serves this model.")
            if self.waiting >= MAX_WAITING:
                raise RelayError(503, "queue_full", "The relay request queue is full.")
            self.waiting += 1
            try:
                async with asyncio.timeout_at(deadline):
                    await self.changed.wait()
            except TimeoutError as exc:
                raise RelayError(503, "workers_busy", "All matching worker slots are busy.") from exc
            finally:
                self.waiting -= 1

    def release(self, job):
        if job.worker.jobs.pop(job.id, None):
            self.notify()

    def abandon(self, job):
        if job.abandoned or job.id not in job.worker.jobs:
            return
        job.abandoned = True
        task = asyncio.create_task(self.cancel(job))
        self.cleanup.add(task)
        task.add_done_callback(self.cleanup.discard)

    async def cancel(self, job):
        try:
            async with asyncio.timeout(5):
                if job.id in job.worker.jobs:
                    await job.worker.send({"type": "cancel", "id": job.id})
                while job.id in job.worker.jobs:
                    await self.changed.wait()
        except (TimeoutError, OSError, RuntimeError, WebSocketDisconnect):
            await self.close(job.worker, 1011)

    async def close(self, worker, code):
        if worker.closing:
            return
        worker.closing = True
        self.workers.pop(worker.id, None)
        for job in list(worker.jobs.values()):
            job.inbox.put_nowait(("error", RelayError(502, "worker_disconnected", "The worker disconnected.")))
            self.release(job)
        self.notify()
        with suppress(RuntimeError, OSError, WebSocketDisconnect):
            await worker.ws.close(code=code)

    def record(self, pool, model, job, status, started):
        self.counts["requests"] += 1
        self.counts["succeeded" if 200 <= status < 300 else "failed"] += 1
        fallback = pool == "fast" and job is not None and job.worker.pool == "slow"
        self.counts["fallbacks"] += int(fallback)
        self.activity.appendleft({"timestamp": time.time(), "model": model, "pool": pool, "status": status,
                                  "worker": job.worker.name if job else None, "fallback": fallback,
                                  "ms": round((time.monotonic() - started) * 1000)})

    def status(self):
        return {"workers": [{"name": worker.name, "pool": worker.pool, "models": worker.models,
                             "slots": worker.slots, "busy": len(worker.jobs), "since": worker.connected_at}
                            for worker in self.workers.values() if not worker.closing],
                "counts": dict(self.counts), "waiting": self.waiting, "activity": list(self.activity)}


relay = Relay()
app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


class ResponseHeaders:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        async def send_with_headers(message):
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["Cache-Control"] = "no-store"
                headers["X-Content-Type-Options"] = "nosniff"
                headers["Referrer-Policy"] = "no-referrer"
                headers["Content-Security-Policy"] = (
                    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; "
                    "img-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'"
                )
            await send(message)

        await self.app(scope, receive, send_with_headers)


app.add_middleware(ResponseHeaders)


@app.exception_handler(RelayError)
async def handle_error(_, error):
    headers = {"WWW-Authenticate": "Bearer"} if error.status == 401 else {}
    if error.status == 503:
        headers["Retry-After"] = "5"
    return JSONResponse(error.payload(), status_code=error.status, headers=headers)


@app.get("/healthz")
async def health():
    return {"status": "ok"}


@app.get("/")
async def dashboard():
    return FileResponse(STATIC / "index.html")


@app.post("/dashboard/session")
async def login(request: Request):
    if request.headers.get("content-type", "").split(";")[0] != "application/json":
        raise RelayError(415, "invalid_content_type", "Send application/json.")
    body = await read_json(request, 1024)
    if not equals(body.get("password"), DASHBOARD_PASSWORD):
        raise RelayError(401, "invalid_password", "Invalid dashboard password.")
    payload = f"{int(time.time()) + SESSION_SECONDS}.{secrets.token_hex(16)}"
    response = Response(status_code=204)
    response.set_cookie(COOKIE, f"{payload}.{session_signature(payload)}", max_age=SESSION_SECONDS,
                        secure=True, httponly=True, samesite="strict")
    return response


@app.delete("/dashboard/session")
async def logout():
    response = Response(status_code=204)
    response.delete_cookie(COOKIE, secure=True, httponly=True, samesite="strict")
    return response


def require_dashboard(request):
    if not dashboard_session(request):
        raise RelayError(401, "login_required", "Sign in to the dashboard.")


@app.get("/dashboard/status")
async def status(request: Request):
    require_dashboard(request)
    return relay.status()


def validate_registration(frame):
    if not isinstance(frame, dict) or frame.get("type") != "register" or frame.get("protocol") != PROTOCOL:
        raise ValueError("Invalid registration")
    name, pool, slots, models = (frame.get(field) for field in ("name", "pool", "slots", "models"))
    if not isinstance(name, str) or not name.strip() or len(name) > 80 or not name.isprintable():
        raise ValueError("Invalid worker name")
    if pool not in POOLS or type(slots) is not int or not 1 <= slots <= MAX_SLOTS:
        raise ValueError("Invalid worker capacity")
    if not isinstance(models, list) or not 1 <= len(models) <= MAX_MODELS or any(
        not isinstance(model, str) or not model.strip() or len(model) > 200 or not model.isprintable() for model in models
    ):
        raise ValueError("Invalid worker models")
    return name, pool, slots, list(dict.fromkeys(models))


def receive_frame(worker, frame):
    if not isinstance(frame, dict) or not isinstance(frame.get("id"), str):
        raise ValueError("Invalid worker frame")
    job = worker.jobs.get(frame["id"])
    if job is None:
        return
    kind = frame.get("type")
    if kind in {"end", "error", "cancelled"}:
        if not job.abandoned:
            error = RelayError(502, "backend_error", "The worker could not complete the local model request.")
            job.inbox.put_nowait(("end", None) if kind == "end" and job.has_headers else ("error", error))
        relay.release(job)
    elif job.abandoned:
        return
    elif kind == "headers" and not job.has_headers:
        status, content_type = frame.get("status"), frame.get("content_type")
        if type(status) is not int or not 200 <= status <= 599 or not isinstance(content_type, str):
            raise ValueError("Invalid backend headers")
        job.has_headers = True
        job.inbox.put_nowait((kind, (status, content_type.split(";", 1)[0].strip().lower())))
    elif kind == "chunk" and job.has_headers:
        data = base64.b64decode(frame["data"], validate=True)
        if not data or len(data) > CHUNK_SIZE:
            raise ValueError("Invalid backend chunk")
        if job.buffered + len(data) > MAX_BUFFER or job.inbox.qsize() >= 128:
            job.inbox.put_nowait(("error", RelayError(502, "buffer_full", "The response consumer fell behind.")))
            relay.abandon(job)
        else:
            job.buffered += len(data)
            job.inbox.put_nowait((kind, data))
    else:
        raise ValueError("Unexpected worker frame")


@app.websocket("/worker")
async def worker_connect(ws: WebSocket):
    if not authorized(ws, WORKER_TOKEN):
        await ws.close(code=1008)
        return
    await ws.accept()
    worker = None
    code = 1000
    try:
        fields = validate_registration(await asyncio.wait_for(ws.receive_json(), 10))
        if len(relay.workers) >= MAX_WORKERS:
            await ws.close(code=1013)
            return
        worker = Worker(ws, *fields)
        await worker.send({"type": "registered", "id": worker.id})
        relay.workers[worker.id] = worker
        relay.notify()
        while not worker.closing:
            receive_frame(worker, await ws.receive_json())
    except (ValueError, TypeError, KeyError, TimeoutError, RecursionError):
        code = 1008
    except (OSError, WebSocketDisconnect):
        pass
    finally:
        if worker:
            await relay.close(worker, code)
        elif code != 1000:
            await ws.close(code=code)


def require_pool(pool):
    if pool not in POOLS:
        raise RelayError(404, "unknown_pool", "Use the fast or slow route.")


@app.get("/v1/models")
@app.get("/{pool}/v1/models")
async def models(request: Request):
    if not authorized(request, API_TOKEN):
        raise RelayError(401, "invalid_api_key", "A valid API bearer token is required.")
    pool = request.path_params.get("pool", "fast")
    require_pool(pool)
    names = {model for worker in relay.workers.values() if pool == "fast" or worker.pool == pool
             for model in worker.models}
    return {"object": "list", "data": [{"id": name, "object": "model", "created": 0, "owned_by": "local"}
                                       for name in sorted(names)]}


async def until_disconnect(request, awaitable):
    async def watch():
        while (await request.receive())["type"] != "http.disconnect":
            pass

    operation = asyncio.create_task(awaitable)
    disconnect = asyncio.create_task(watch())
    try:
        await asyncio.wait({operation, disconnect}, return_when=asyncio.FIRST_COMPLETED)
        if operation.done():
            return operation.result()
        raise ClientDisconnect()
    finally:
        operation.cancel()
        disconnect.cancel()
        await asyncio.gather(operation, disconnect, return_exceptions=True)


@app.post("/v1/chat/completions")
@app.post("/{pool}/v1/chat/completions")
async def chat(request: Request):
    if not authorized(request, API_TOKEN):
        raise RelayError(401, "invalid_api_key", "A valid API bearer token is required.")
    return await completion(request, request.path_params.get("pool", "fast"))


@app.post("/dashboard/chat/{pool}")
async def dashboard_chat(request: Request, pool: str):
    require_dashboard(request)
    return await completion(request, pool)


async def completion(request, pool):
    require_pool(pool)
    body = await read_json(request, MAX_REQUEST)
    model = body.get("model")
    if not isinstance(model, str) or not model.strip() or len(model) > 200 or not model.isprintable():
        raise RelayError(400, "invalid_model", "Provide a model name from the models endpoint.")
    if not isinstance(body.get("messages"), list) or type(body.get("stream", False)) is not bool:
        raise RelayError(400, "invalid_request", "Provide a messages array and a boolean stream option.")
    # Bound the serialized WebSocket frame as well as the incoming request.
    if len(json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()) > MAX_REQUEST:
        raise RelayError(413, "payload_too_large", "The forwarded request body is too large.")
    return await complete_job(request, pool, model, body)


async def complete_job(request, pool, model, body):
    started = time.monotonic()
    job = None
    handed_off = False
    outcome = 499
    deadline = None

    async def dispatch():
        nonlocal job, deadline
        job = await relay.reserve(pool, model)
        deadline = asyncio.get_running_loop().time() + JOB_SECONDS
        async with asyncio.timeout_at(deadline):
            await job.worker.send({"type": "job", "id": job.id, "body": body})
            _, (status, content_type) = await job.next_frame()
            if 200 <= status < 300 and body.get("stream"):
                if content_type != "text/event-stream":
                    raise RelayError(502, "invalid_backend_response", "The local backend did not return an SSE stream.")
                return status, None
            raw = bytearray()
            while True:
                kind, data = await job.next_frame()
                if kind == "end":
                    break
                raw.extend(data)
                if len(raw) > MAX_RESPONSE:
                    raise RelayError(502, "response_too_large", "The local model response exceeded 8 MiB.")
            if content_type not in {"application/json", "application/problem+json"}:
                mapped = status if 400 <= status < 600 else 502
                raise RelayError(mapped, "invalid_backend_response", "The local backend did not return JSON.")
            return status, bytes(raw)

    try:
        status, raw = await until_disconnect(request, dispatch())
        if raw is None:
            response = RelayStream(job, deadline, pool, model, status, started)
            handed_off = True
            return response
        outcome = status
        return Response(raw, status_code=status, media_type="application/json")
    except TimeoutError as exc:
        outcome = 504
        raise RelayError(504, "worker_timeout", "The local model request timed out.") from exc
    except RelayError as exc:
        outcome = exc.status
        raise
    except (WebSocketDisconnect, RuntimeError, OSError) as exc:
        outcome = 502
        raise RelayError(502, "worker_disconnected", "The worker disconnected.") from exc
    except ClientDisconnect:
        return Response(status_code=499)
    finally:
        if not handed_off:
            if job:
                relay.abandon(job)
            relay.record(pool, model, job, outcome, started)


class RelayStream(StreamingResponse):
    def __init__(self, job, deadline, pool, model, status, started):
        self.job = job
        self.deadline = deadline
        self.pool = pool
        self.model = model
        self.started = started
        self.outcome = 499
        super().__init__(self.chunks(), status_code=status, media_type="text/event-stream")

    async def chunks(self):
        try:
            while True:
                async with asyncio.timeout_at(self.deadline):
                    kind, data = await self.job.next_frame()
                if kind == "end":
                    self.outcome = self.status_code
                    return
                yield data
        except TimeoutError:
            error = RelayError(504, "worker_timeout", "The local model request timed out.")
        except RelayError as exc:
            error = exc
        self.outcome = error.status
        yield b"\n\ndata: " + json.dumps(error.payload()).encode() + b"\n\n"

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            relay.abandon(self.job)
            relay.record(self.pool, self.model, self.job, self.outcome, self.started)
