import asyncio
import contextlib
import json
import os
import secrets
import socket
import subprocess
import sys
import unittest

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse


def listener():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    return sock


class RelayIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tokens = {key: secrets.token_hex(32) for key in (
            "RELAY_API_TOKEN", "RELAY_WORKER_TOKEN", "RELAY_DASHBOARD_PASSWORD"
        )}
        os.environ.update(self.tokens)
        from relay import server

        # The integration runs as one scenario so credentials are bound once at import.
        self.server_module = server
        self.auth = {"Authorization": "Bearer " + self.tokens["RELAY_API_TOKEN"]}
        self.children = []
        self.addCleanup(self.cleanup_children)
        self.block = asyncio.Event()
        self.entered = asyncio.Event()
        self.cancelled = asyncio.Event()
        backend = FastAPI()

        @backend.post("/v1/chat/completions")
        async def chat(request: Request):
            data = await request.json()
            local_model = data["model"]
            hold = data["messages"][0]["content"] == "hold"
            if data.get("stream"):
                async def sse():
                    try:
                        yield f'data: {json.dumps({"served_by": local_model})}\n\n'
                        if hold:
                            await self.block.wait()
                        yield "data: [DONE]\n\n"
                    finally:
                        if hold and not self.block.is_set():
                            self.cancelled.set()
                return StreamingResponse(sse(), media_type="text/event-stream")
            if hold:
                self.entered.set()
                await self.block.wait()
            return {"served_by": local_model}

        self.backend_url = await self.serve(backend)
        self.url = await self.serve(server.app)
        self.client = httpx.AsyncClient(base_url=self.url, headers=self.auth, timeout=5)
        self.addAsyncCleanup(self.client.aclose)

    async def serve(self, app):
        sock = listener()
        self.addCleanup(sock.close)
        port = sock.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="warning", ws="websockets-sansio", lifespan="off"))
        task = asyncio.create_task(server.serve(sockets=[sock]))

        async def stop():
            server.should_exit = True
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(task, 5)

        self.addAsyncCleanup(stop)
        async with asyncio.timeout(5):
            while not server.started:
                await asyncio.sleep(.01)
        return f"http://127.0.0.1:{port}"

    def start_worker(self, pool):
        process = subprocess.Popen([sys.executable, "-m", "relay.worker", "--server", self.url, "--pool", pool,
                                    "--name", f"{pool}-fixture", "--backend", self.backend_url + "/v1",
                                    "--model", f"assistant={pool}-local"],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.children.append(process)
        return process

    def cleanup_children(self):
        for process in self.children:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=5)

    async def wait_for(self, predicate):
        async with asyncio.timeout(8):
            while not predicate():
                await asyncio.sleep(.02)

    def job(self, *, hold=False, stream=False):
        return {"model": "assistant", "messages": [{"role": "user", "content": "hold" if hold else "hi"}],
                "stream": stream}

    async def test_transport_and_pool_policy(self):
        relay = self.server_module.relay
        fast_url = "/fast/v1/chat/completions"
        slow_url = "/slow/v1/chat/completions"
        async with httpx.AsyncClient(base_url=self.url) as anonymous:
            self.assertEqual((await anonymous.get("/v1/models")).status_code, 401)
            self.assertEqual((await anonymous.get("/dashboard/status")).status_code, 401)
        self.assertEqual((await self.client.post(fast_url, json=self.job())).json()["error"]["code"], "no_worker")

        fast = self.start_worker("fast")
        await self.wait_for(lambda: len(relay.workers) == 1)
        self.assertEqual((await self.client.get("/slow/v1/models")).json()["data"], [])
        self.assertEqual((await self.client.post(slow_url, json=self.job())).status_code, 503)
        self.start_worker("slow")
        await self.wait_for(lambda: len(relay.workers) == 2)
        self.assertEqual((await self.client.get("/v1/models")).json()["data"][0]["id"], "assistant")
        self.assertEqual((await self.client.post(fast_url, json=self.job())).json()["served_by"], "fast-local")

        busy = asyncio.create_task(self.client.post(fast_url, json=self.job(hold=True)))
        try:
            await asyncio.wait_for(self.entered.wait(), 4)
            self.assertEqual((await self.client.post(fast_url, json=self.job())).json()["served_by"], "slow-local")
            self.assertEqual((await self.client.post(slow_url, json=self.job())).json()["served_by"], "slow-local")
        finally:
            self.block.set()
            self.assertEqual((await busy).json()["served_by"], "fast-local")

        self.block.clear()
        async with self.client.stream("POST", fast_url, json=self.job(hold=True, stream=True)) as response:
            self.assertEqual(response.status_code, 200)
            frames = response.aiter_lines()
            self.assertIn('"served_by": "fast-local"', await anext(frames))
        await asyncio.wait_for(self.cancelled.wait(), 4)
        await self.wait_for(lambda: all(not worker.jobs for worker in relay.workers.values()))

        async with self.client.stream("POST", fast_url, json=self.job(stream=True)) as response:
            self.assertIn(b"data: [DONE]", await response.aread())
        fast.terminate()
        await self.wait_for(lambda: len(relay.workers) == 1)
        self.assertEqual((await self.client.post(fast_url, json=self.job())).json()["served_by"], "slow-local")
        self.assertEqual(relay.counts["fallbacks"], 2)
