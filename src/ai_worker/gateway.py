"""HTTP gateway untuk klien tanpa NATS (mis. n8n): `python -m ai_worker.gateway`.

    POST /v1/jobs[?wait=<detik>]      kirim job (schema sama dengan pesan NATS; job_id opsional)
    GET  /v1/jobs/{job_id}[?wait=..]  status / hasil job
    GET  /healthz                     koneksi NATS + KV

Status dibaca dari JetStream KV `AI_JOB_STATE` (sumber kebenaran yang sama dengan worker).
`wait` > 0 menunggu sampai job `completed`/`failed` atau waktu habis (200 jika selesai, 202 jika belum).
POST dengan job_id yang sudah selesai langsung mengembalikan hasil tersimpan tanpa inference ulang.
Autentikasi: header `Authorization: Bearer <GATEWAY_API_KEY>` atau `X-API-Key` (jika key diset).
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import logging
import signal
import sys
import time
import uuid
from typing import Any

import nats.errors
from aiohttp import web
from pydantic import ValidationError

from .config import Settings
from .errors import ClaimConflictError, InvalidJobError
from .log import setup_logging
from .models import JobState, JobStatus, parse_job
from .sinks import JetStreamPublisher
from .state import JobStateStore

log = logging.getLogger("ai_worker.gateway")

TERMINAL = (JobStatus.COMPLETED, JobStatus.FAILED)
# Kegagalan sementara NATS (restart, reconnect) — termasuk nats.errors.TimeoutError.
NATS_ERRORS = (TimeoutError, nats.errors.Error)
POLL_INTERVAL = 0.5
SETTINGS_KEY: web.AppKey[Settings] = web.AppKey("settings", Settings)


def job_view(job_id: str, state: JobState | None) -> dict[str, Any]:
    if state is None:
        return {"job_id": job_id, "status": "unknown", "attempts": 0, "error": None, "result": None}
    return {
        "job_id": job_id,
        "status": state.status.value,
        "attempts": state.attempts,
        "error": state.error,
        "result": state.result.model_dump(mode="json") if state.result else None,
        "result_stored": state.result_stored if state.status == JobStatus.COMPLETED else None,
        "updated_at": state.updated_at.isoformat(),
    }


class Gateway:
    def __init__(self, settings: Settings, store: JobStateStore, js: JetStreamPublisher,
                 health: Any = None) -> None:
        self.s = settings
        self.store = store
        self.js = js
        self._health = health  # callable -> bool (koneksi NATS)
        # Di-set saat gateway dimatikan: long-poll segera dijawab dengan status terakhir.
        self.stopping = asyncio.Event()

    # ------------------------------------------------------------------ app
    def app(self) -> web.Application:
        app = web.Application(middlewares=[self._auth], client_max_size=self.s.max_payload_bytes + 1024)
        app[SETTINGS_KEY] = self.s
        app.router.add_get("/healthz", self.healthz)
        app.router.add_post("/v1/jobs", self.submit)
        app.router.add_get("/v1/jobs/{job_id}", self.get_job)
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

    def _wait_param(self, request: web.Request) -> float:
        raw = request.query.get("wait", "0")
        try:
            wait = float(raw)
        except ValueError:
            raise web.HTTPBadRequest(text=json.dumps({"error": f"wait tidak valid: {raw}"}),
                                     content_type="application/json") from None
        return max(0.0, min(wait, self.s.gateway_max_wait))

    # ------------------------------------------------------------- handlers
    async def healthz(self, request: web.Request) -> web.Response:
        ok = bool(self._health()) if self._health else True
        return web.json_response({"status": "ok" if ok else "nats_disconnected"}, status=200 if ok else 503)

    async def submit(self, request: web.Request) -> web.Response:
        wait = self._wait_param(request)
        raw = await request.read()
        try:
            data = json.loads(raw)
        except ValueError:
            return web.json_response({"error": "body bukan JSON yang valid"}, status=400)
        if isinstance(data, dict) and not data.get("job_id"):
            data["job_id"] = uuid.uuid4().hex
        payload = json.dumps(data).encode()
        try:
            job = parse_job(payload, max_bytes=self.s.max_payload_bytes, max_tokens_cap=self.s.llm_max_tokens_cap)
        except InvalidJobError as exc:
            return web.json_response({"error": str(exc)}, status=400)

        try:
            state, _ = await self.store.get(job.job_id)
            if state is None:
                try:
                    await self.store.claim(job.job_id, JobState(status=JobStatus.QUEUED, worker_id="gateway"), None)
                    state = JobState(status=JobStatus.QUEUED, worker_id="gateway")
                except ClaimConflictError:
                    state, _ = await self.store.get(job.job_id)
            if state is None or state.status == JobStatus.QUEUED:
                # Publish ulang aman: dedup JetStream (Nats-Msg-Id) + idempotency KV di worker.
                await self.js.publish(self.s.nats_subject, job.model_dump_json(exclude_none=True).encode(),
                                      timeout=self.s.nats_publish_timeout,
                                      headers={"Nats-Msg-Id": f"job-{job.job_id}"})
                log.info("job diterima", extra={"job_id": job.job_id, "agent": job.metadata.get("agent")})
        except NATS_ERRORS as exc:
            log.warning("NATS tidak tersedia saat menerima job", extra={"job_id": job.job_id, "error": repr(exc)})
            return self._unavailable(job.job_id, "job belum tentu diterima")
        return await self._respond(job.job_id, wait)

    @staticmethod
    def _unavailable(job_id: str, detail: str) -> web.Response:
        """503 eksplisit + job_id: aman diulang (idempotent per job_id)."""
        return web.json_response(
            {"job_id": job_id, "status": "unavailable", "error": f"NATS sementara tidak tersedia ({detail}); "
             "ulangi request dengan job_id yang sama"},
            status=503, headers={"Retry-After": "5"})

    async def get_job(self, request: web.Request) -> web.Response:
        job_id = request.match_info["job_id"]
        return await self._respond(job_id, self._wait_param(request), unknown_status=404)

    async def _respond(self, job_id: str, wait: float, unknown_status: int = 202) -> web.Response:
        deadline = time.monotonic() + wait
        state: JobState | None = None
        read_ok = False
        while True:
            try:
                state, _ = await self.store.get(job_id)
                read_ok = True
            except ValidationError:
                return web.json_response({"error": "status job tidak terbaca"}, status=500)
            except NATS_ERRORS as exc:
                # NATS restart/redeploy: terus coba sampai batas wait, jangan bocorkan TimeoutError (→ 504).
                log.warning("gagal membaca status job, mencoba lagi", extra={"job_id": job_id, "error": repr(exc)})
            terminal = state is not None and state.status in TERMINAL
            if terminal or time.monotonic() >= deadline or self.stopping.is_set():
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stopping.wait(), POLL_INTERVAL)
        if not read_ok:
            return self._unavailable(job_id, "status job tidak terbaca")
        body = job_view(job_id, state)
        if state is None:
            return web.json_response(body, status=unknown_status)
        return web.json_response(body, status=200 if state.status in TERMINAL else 202)


# ---------------------------------------------------------------------- main
async def _connect(settings: Settings, stop: asyncio.Event):
    import nats
    from nats.js.errors import BucketNotFoundError

    servers = [u.strip() for u in settings.nats_url.split(",")]
    opts: dict[str, Any] = {"servers": servers, "name": f"ai-queue-gateway:{settings.worker_id}",
                            "max_reconnect_attempts": -1, "reconnect_time_wait": 2}
    if settings.nats_user:
        opts["user"] = settings.nats_user
        opts["password"] = settings.nats_password.get_secret_value() if settings.nats_password else None
    if settings.nats_token:
        opts["token"] = settings.nats_token.get_secret_value()
    nc = await asyncio.wait_for(nats.connect(**opts), settings.nats_connect_timeout)
    js = nc.jetstream(timeout=settings.nats_publish_timeout)
    # Bucket KV dibuat oleh worker; tunggu sampai tersedia.
    while not stop.is_set():
        try:
            kv = await js.key_value(settings.nats_kv_bucket)
            return nc, js, kv
        except BucketNotFoundError:
            log.info("menunggu KV bucket dibuat worker", extra={"bucket": settings.nats_kv_bucket})
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), 3)
    raise SystemExit(0)


async def serve(settings: Settings) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    nc, js, kv = await _connect(settings, stop)
    gw = Gateway(settings, JobStateStore(kv), js, health=lambda: nc.is_connected)
    runner = web.AppRunner(gw.app(), access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, settings.gateway_host, settings.gateway_port)
    await site.start()
    if not settings.gateway_api_key:
        log.warning("GATEWAY_API_KEY kosong: gateway tanpa autentikasi")
    log.info("gateway siap", extra={"port": settings.gateway_port, "subject": settings.nats_subject})
    await stop.wait()
    log.info("gateway berhenti")
    gw.stopping.set()  # long-poll yang berjalan langsung dijawab 202 + status terakhir
    await runner.cleanup()
    with contextlib.suppress(Exception):
        await asyncio.wait_for(nc.drain(), 10)


def main() -> int:
    try:
        settings = Settings()
    except ValidationError as exc:
        setup_logging("ERROR")
        log.error("konfigurasi tidak valid",
                  extra={"errors": exc.errors(include_url=False, include_input=False)})
        return 2
    setup_logging(settings.log_level, service="ai-queue-gateway", worker_id=settings.worker_id)
    try:
        asyncio.run(serve(settings))
    except (TimeoutError, OSError) as exc:
        log.error("gagal start gateway", extra={"error": repr(exc)})
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
