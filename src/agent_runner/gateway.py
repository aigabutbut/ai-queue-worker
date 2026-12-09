"""HTTP gateway agent-runner untuk klien tanpa NATS (n8n): `python -m agent_runner.gateway`.

    POST /v1/runs[?wait=<detik>]      kirim job (schema = pesan jobs.agent.run; job_id opsional)
    GET  /v1/runs/{job_id}[?wait=..]  status / hasil
    DELETE /v1/runs/{job_id}[?reason=..&wait=..]  cancel (CANCEL_ENABLED; 200 cancelled, 202 masih dihentikan,
                                                  409 sudah selesai)
    GET  /healthz                     koneksi NATS (tanpa auth)

Bentuk respons sama dengan gateway worker (`job_id`, `status`, `attempts`, `error`, `result`):
200 bila selesai (`completed` / `failed`), 202 bila belum, 503 + Retry-After bila NATS sementara tidak tersedia.
Repo diperiksa terhadap REPOS di sini juga, agar n8n langsung tahu bila repo tidak diizinkan (400).
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import logging
import re
import signal
import sys
import time
import uuid
from typing import Any

import nats
import nats.errors
from aiohttp import web
from nats.js.errors import BucketNotFoundError
from pydantic import ValidationError

from ai_worker.log import setup_logging
from ai_worker.models import JOB_ID_PATTERN
from ai_worker.natsauth import auth_options

from .cancel import request_run_cancel
from .config import RunnerSettings
from .executor import Executor, UnknownRepo
from .models import InvalidRunJob, RunState, RunStatus, parse_run_job
from .processor import ClaimConflict, RunStateStore

log = logging.getLogger("agent_runner.gateway")

TERMINAL = (RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED)
NATS_ERRORS = (TimeoutError, nats.errors.Error)
POLL_INTERVAL = 1.0


def run_view(job_id: str, state: RunState | None) -> dict[str, Any]:
    if state is None:
        return {"job_id": job_id, "status": "unknown", "attempts": 0, "error": None, "result": None}
    view = {
        "job_id": job_id,
        "status": state.status.value,
        "attempts": state.attempts,
        "error": state.error,
        "result": state.result.model_dump(mode="json") if state.result else None,
        "updated_at": state.updated_at.isoformat(),
    }
    if state.cancel_requested is not None:
        view["cancel_requested"] = state.cancel_requested.model_dump(mode="json")
    return view


class RunnerGateway:
    def __init__(self, settings: RunnerSettings, store: RunStateStore, js: Any, health: Any = None,
                 nc: Any = None) -> None:
        self.s = settings
        self.store = store
        self.js = js
        self._nc = nc  # core NATS untuk sinyal cancel (boleh hilang; runner juga mengecek KV berkala)
        self._health = health
        self._repos = Executor(settings)
        self.stopping = asyncio.Event()

    def app(self) -> web.Application:
        app = web.Application(middlewares=[self._auth], client_max_size=self.s.max_patch_bytes + 64 * 1024)
        app.router.add_get("/healthz", self.healthz)
        app.router.add_post("/v1/runs", self.submit)
        app.router.add_get("/v1/runs/{job_id}", self.get_run)
        app.router.add_delete("/v1/runs/{job_id}", self.cancel)
        return app

    @web.middleware
    async def _auth(self, request: web.Request, handler):
        key = self.s.gateway_api_key.get_secret_value() if self.s.gateway_api_key else None
        if key and request.path != "/healthz":
            supplied = request.headers.get("X-API-Key") or ""
            auth = request.headers.get("Authorization", "")
            if auth.lower().startswith("bearer "):
                supplied = auth[7:].strip()
            if not hmac.compare_digest(supplied.encode(), key.encode()):
                return web.json_response({"error": "unauthorized"}, status=401)
        return await handler(request)

    def _wait(self, request: web.Request) -> float:
        raw = request.query.get("wait", "0")
        try:
            return max(0.0, min(float(raw), self.s.gateway_max_wait))
        except ValueError:
            raise web.HTTPBadRequest(text=json.dumps({"error": f"wait tidak valid: {raw}"}),
                                     content_type="application/json") from None

    async def healthz(self, request: web.Request) -> web.Response:
        ok = bool(self._health()) if self._health else True
        return web.json_response({"status": "ok" if ok else "nats_disconnected"}, status=200 if ok else 503)

    async def submit(self, request: web.Request) -> web.Response:
        wait = self._wait(request)
        try:
            data = json.loads(await request.read())
        except ValueError:
            return web.json_response({"error": "body bukan JSON yang valid"}, status=400)
        if isinstance(data, dict) and not data.get("job_id"):
            data["job_id"] = f"run-{uuid.uuid4().hex}"
        try:
            job = parse_run_job(json.dumps(data).encode(), max_patch_bytes=self.s.max_patch_bytes)
            self._repos.repo_spec(job)
        except (InvalidRunJob, UnknownRepo) as exc:
            return web.json_response({"error": str(exc)}, status=400)
        try:
            state, _ = await self.store.get(job.job_id)
            if state is None:
                with contextlib.suppress(ClaimConflict):
                    await self.store.claim(job.job_id, RunState(status=RunStatus.QUEUED, runner_id="gateway"), None)
                state, _ = await self.store.get(job.job_id)
            if state is None or state.status == RunStatus.QUEUED:
                await self.js.publish(self.s.nats_subject, job.model_dump_json(exclude_none=True).encode(),
                                      timeout=self.s.nats_publish_timeout,
                                      headers={"Nats-Msg-Id": f"run-{job.job_id}"})
                log.info("run diterima", extra={"job_id": job.job_id, "repo": job.repo, "task": job.task})
        except NATS_ERRORS as exc:
            log.warning("NATS tidak tersedia", extra={"job_id": job.job_id, "error": repr(exc)})
            return self._unavailable(job.job_id)
        return await self._respond(job.job_id, wait)

    async def cancel(self, request: web.Request) -> web.Response:
        if not self.s.cancel_enabled:
            return web.json_response({"error": "cancel run dinonaktifkan (CANCEL_ENABLED=false)",
                                      "reason": "cancel_disabled"}, status=403)
        job_id = request.match_info["job_id"]
        if not re.fullmatch(JOB_ID_PATTERN, job_id):
            return web.json_response({"error": "job_id tidak valid"}, status=400)
        wait = self._wait(request)
        reason = (request.query.get("reason") or "dibatalkan lewat gateway runner").strip()[:200]
        try:
            out = await request_run_cancel(self.store, job_id, reason=reason, by="gateway")
        except NATS_ERRORS as exc:
            log.warning("NATS tidak tersedia saat cancel", extra={"job_id": job_id, "error": repr(exc)})
            return self._unavailable(job_id)
        log.info("cancel run diminta", extra={"job_id": job_id, "outcome": out.outcome, "reason": reason})
        if out.signal:
            payload = json.dumps({"job_id": job_id, "reason": reason}).encode()
            try:
                await (self._nc or self.js).publish(self.s.nats_cancel_subject, payload)
            except Exception as exc:  # sinyal boleh hilang: runner menemukannya di cek KV berikutnya
                log.warning("sinyal cancel gagal terkirim", extra={"job_id": job_id, "error": repr(exc)})
        if out.outcome == "conflict":
            return web.json_response(run_view(job_id, out.state), status=409)
        return await self._respond(job_id, wait if out.outcome == "cancelling" else 0.0)

    async def get_run(self, request: web.Request) -> web.Response:
        return await self._respond(request.match_info["job_id"], self._wait(request), unknown_status=404)

    @staticmethod
    def _unavailable(job_id: str) -> web.Response:
        return web.json_response({"job_id": job_id, "status": "unavailable",
                                  "error": "NATS sementara tidak tersedia; ulangi dengan job_id yang sama"},
                                 status=503, headers={"Retry-After": "5"})

    async def _respond(self, job_id: str, wait: float, unknown_status: int = 202) -> web.Response:
        deadline = time.monotonic() + wait
        state: RunState | None = None
        read_ok = False
        while True:
            try:
                state, _ = await self.store.get(job_id)
                read_ok = True
            except NATS_ERRORS as exc:
                log.warning("gagal membaca status run", extra={"job_id": job_id, "error": repr(exc)})
            if (state is not None and state.status in TERMINAL) or time.monotonic() >= deadline \
                    or self.stopping.is_set():
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stopping.wait(), POLL_INTERVAL)
        if not read_ok:
            return self._unavailable(job_id)
        body = run_view(job_id, state)
        if state is None:
            return web.json_response(body, status=unknown_status)
        return web.json_response(body, status=200 if state.status in TERMINAL else 202)


async def serve(settings: RunnerSettings) -> int:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    nc = await asyncio.wait_for(nats.connect(servers=[u.strip() for u in settings.nats_url.split(",")],
                                             name=f"agent-runner-gateway:{settings.runner_id}",
                                             max_reconnect_attempts=-1, reconnect_time_wait=2,
                                             **auth_options(settings.nats_user, settings.nats_password,
                                                            settings.nats_token)),
                                settings.nats_connect_timeout)
    js = nc.jetstream(timeout=settings.nats_publish_timeout)
    kv = None
    while kv is None and not stop.is_set():
        try:
            kv = await js.key_value(settings.nats_kv_bucket)
        except BucketNotFoundError:
            log.info("menunggu KV dibuat runner", extra={"bucket": settings.nats_kv_bucket})
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), 3)
    if kv is None:
        await nc.close()
        return 0
    gw = RunnerGateway(settings, RunStateStore(kv), js, health=lambda: nc.is_connected, nc=nc)
    runner = web.AppRunner(gw.app(), access_log=None)
    await runner.setup()
    await web.TCPSite(runner, settings.gateway_host, settings.gateway_port).start()
    if not settings.gateway_api_key:
        log.warning("GATEWAY_API_KEY kosong: gateway runner tanpa autentikasi")
    log.info("gateway runner siap", extra={"port": settings.gateway_port})
    await stop.wait()
    gw.stopping.set()
    await runner.cleanup()
    with contextlib.suppress(Exception):
        await asyncio.wait_for(nc.drain(), 10)
    return 0


def main() -> int:
    try:
        settings = RunnerSettings()
    except ValidationError as exc:
        print(f"konfigurasi gateway runner tidak valid:\n{exc}", file=sys.stderr)
        return 2
    setup_logging(settings.log_level, worker_id=settings.runner_id, service="agent-runner-gateway")
    try:
        return asyncio.run(serve(settings))
    except (TimeoutError, OSError) as exc:
        log.error("gagal start gateway runner", extra={"error": repr(exc)})
        return 1


if __name__ == "__main__":
    sys.exit(main())
