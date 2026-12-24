"""HTTP gateway untuk klien tanpa NATS (mis. n8n): `python -m ai_worker.gateway`.

    POST /v1/jobs[?wait=<detik>]      kirim job (schema sama dengan pesan NATS; job_id opsional)
    GET  /v1/jobs/{job_id}[?wait=..]  status / hasil job
    GET  /v1/routes                   daftar jenis job (kind) yang bisa dirutekan
    GET  /healthz                     koneksi NATS + KV

Routing (V3): dengan tabel rute (ROUTES_JSON / ROUTES_FILE), job dengan `kind` dipublish ke subject rute itu dan
job tanpa `kind` ke rute DEFAULT_KIND. Tanpa tabel rute gateway berperilaku v1 (publish ke NATS_SUBJECT) dan body
yang memakai `kind` ditolak 400. Body yang memakai field v2 (`kind`, `task`, `input`) tanpa `schema_version`
otomatis dikirim sebagai schema 2; body tanpa field v2 tetap v1 murni. Field v3 (`data_class`) → schema 3.

Kebijakan data (Langkah 13.1b): kind ber-`provider: cloud` hanya untuk klien yang mencantumkan kind itu di
GATEWAY_CLIENTS_JSON, dan job-nya wajib `data_class: "normal"` (selain itu 403). Job schema 3 diberi
`source_client` = nama klien (nilai dari klien ditimpa).

Status dibaca dari JetStream KV `AI_JOB_STATE` (sumber kebenaran yang sama dengan worker).
`wait` > 0 menunggu sampai job `completed`/`failed` atau waktu habis (200 jika selesai, 202 jika belum).
Backend lokal mati (13.6): rute dengan `escalate.on_down_s` mengirim job baru yang boleh dioper (`escalate_on_fail`,
`data_class: normal`) langsung ke rute cloud. Job sensitif dan yang sudah di antrean tetap menunggu backend lokal.

POST dengan job_id yang sudah selesai langsung mengembalikan hasil tersimpan tanpa inference ulang.
Autentikasi: header `Authorization: Bearer <key>` atau `X-API-Key`. Key = GATEWAY_API_KEY (klien `default`, kind
lokal saja) atau key salah satu klien di GATEWAY_CLIENTS_JSON. Tanpa key sama sekali: tanpa autentikasi, kind lokal.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import re
import signal
import sys
import time
import uuid
from typing import Any

import httpx
import nats.errors
from aiohttp import web
from pydantic import ValidationError

from .cancel import request_cancel
from .clients import ANONYMOUS_CLIENT
from .config import Settings
from .errors import ClaimConflictError, InvalidJobError
from .log import setup_logging
from .models import (
    JOB_ID_PATTERN,
    V2_FIELDS,
    V3_FIELDS,
    WORKER_ONLY_FIELDS,
    JobRequest,
    JobResult,
    JobState,
    JobStatus,
    Routing,
    parse_job,
)
from .natsauth import auth_options
from .quota import CloudQuotaStore
from .routes import Route
from .sinks import JetStreamPublisher
from .state import JobStateStore

log = logging.getLogger("ai_worker.gateway")

TERMINAL = (JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED)
# Kegagalan sementara NATS (restart, reconnect) — termasuk nats.errors.TimeoutError.
NATS_ERRORS = (TimeoutError, nats.errors.Error)
POLL_INTERVAL = 0.5
SETTINGS_KEY: web.AppKey[Settings] = web.AppKey("settings", Settings)
CLIENT_KEY: web.RequestKey[str] = web.RequestKey("ai_queue_client", str)  # nama klien yang terautentikasi


def job_view(job_id: str, state: JobState | None, loaded: JobResult | None = None) -> dict[str, Any]:
    """`loaded`: hasil besar yang dibaca dari stream lewat `result_ref` (tidak ada di KV)."""
    if state is None:
        return {"job_id": job_id, "status": "unknown", "attempts": 0, "error": None, "result": None}
    result = state.result or loaded
    view = {
        "job_id": job_id,
        "status": str(state.status),
        "attempts": state.attempts,
        "error": state.error,
        "partial": state.partial,
        "result": result.model_dump(mode="json") if result else None,
        "result_stored": state.result_stored if state.status == JobStatus.COMPLETED else None,
        "updated_at": state.updated_at.isoformat(),
    }
    if state.result_ref is not None:
        view["result_ref"] = state.result_ref.model_dump(mode="json")
    if state.cancel_requested is not None:
        view["cancel_requested"] = state.cancel_requested.model_dump(mode="json")
    return view


class Gateway:
    def __init__(self, settings: Settings, store: JobStateStore, js: JetStreamPublisher,
                 health: Any = None, nc: Any = None) -> None:
        self.s = settings
        self.store = store
        self.js = js
        self._nc = nc  # core NATS untuk sinyal cancel (bukan JetStream: sinyal boleh hilang)
        self._health = health  # callable -> bool (koneksi NATS)
        self._quota: CloudQuotaStore | None = None  # dibuat malas: bucket dibuat worker cloud
        # Di-set saat gateway dimatikan: long-poll segera dijawab dengan status terakhir.
        self.stopping = asyncio.Event()

    # ------------------------------------------------------------------ app
    def app(self) -> web.Application:
        app = web.Application(middlewares=[self._auth], client_max_size=self.s.max_payload_bytes + 1024)
        app[SETTINGS_KEY] = self.s
        app.router.add_get("/healthz", self.healthz)
        app.router.add_post("/v1/jobs", self.submit)
        app.router.add_get("/v1/jobs/{job_id}", self.get_job)
        app.router.add_delete("/v1/jobs/{job_id}", self.cancel)
        app.router.add_get("/v1/routes", self.routes)
        return app

    @web.middleware
    async def _auth(self, request: web.Request, handler):
        clients = self.s.client_table
        request[CLIENT_KEY] = ANONYMOUS_CLIENT
        if clients.auth_required and request.path != "/healthz":
            supplied = request.headers.get("X-API-Key") or ""
            auth = request.headers.get("Authorization", "")
            if auth.lower().startswith("bearer "):
                supplied = auth[7:].strip()
            name = clients.identify(supplied) if supplied else None
            if name is None:
                return web.json_response({"error": "unauthorized"}, status=401)
            request[CLIENT_KEY] = name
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

    async def routes(self, request: web.Request) -> web.Response:
        table = self.s.route_table
        if table is None:
            return web.json_response({"routing": False, "default_kind": None, "routes": []})
        view = table.public_view()
        for item in view:
            if item.get("cloud_quota"):
                item["quota_today"] = await self._quota_today(item["kind"], item["cloud_quota"]["per_day"])
        return web.json_response({"routing": True, "default_kind": self.s.default_kind, "routes": view})

    async def _quota_today(self, kind: str, per_day: int) -> dict[str, Any] | None:
        """Sisa kuota cloud hari ini (13.5); None = KV kuota belum ada / tidak terbaca (gateway hanya membaca)."""
        try:
            if self._quota is None:
                kv = await asyncio.wait_for(self.js.key_value(self.s.nats_quota_bucket), 2)
                self._quota = CloudQuotaStore(kv, self.s.quota_tz)
            usage = await asyncio.wait_for(self._quota.usage(kind), 2)
        except Exception as exc:
            log.info("kuota cloud tidak terbaca", extra={"kind": kind, "error": repr(exc)})
            return None
        return {"day": usage["day"], "used": usage["used"], "remaining": max(0, per_day - usage["used"]),
                "reserved_unconsumed": usage["reserved_unconsumed"]}

    def _route_for(self, job: JobRequest) -> tuple[str, str | None, Route | None]:
        """(subject, kind, rute) tujuan job. ValueError = kind tidak bisa dirutekan (→ 400)."""
        table = self.s.route_table
        if table is None:
            if job.kind is not None:
                raise ValueError("routing tidak dikonfigurasi di gateway ini (ROUTES_JSON/ROUTES_FILE kosong); "
                                 "kirim tanpa 'kind'")
            return self.s.nats_subject, None, None
        kind = job.kind or self.s.default_kind
        route = table.get(kind)
        if route is None:
            raise ValueError(f"kind {kind!r} tidak dikenal; lihat GET /v1/routes")
        return route.subject, kind, route

    def _policy_error(self, client: str, kind: str | None, route: Route | None, job: JobRequest) -> str | None:
        """Alasan penolakan 403 (Langkah 13.1b), atau None bila boleh."""
        if kind is None or route is None:
            return None
        if not self.s.client_table.allows(client, kind, self.s.route_table):
            return f"klien {client!r} tidak diizinkan memakai kind {kind!r}"
        if route.is_cloud and job.effective_data_class != "normal":
            return (f"kind {kind!r} dikirim ke backend cloud: job wajib menyatakan \"data_class\": \"normal\" "
                    f"(job ini: {job.effective_data_class!r})")
        return None

    def _handed_off(self, job: JobRequest, state: JobState | None) -> tuple[str, JobRequest] | None:
        """(subject cloud, salinan job) bila KV mencatat job ini sudah dioper ke `escalated_to`."""
        if state is None or not state.escalated_to or self.s.route_table is None:
            return None
        target = self.s.route_table.get(state.escalated_to)
        if target is None or not target.is_cloud:
            return None
        return target.subject, job.model_copy(update={
            "schema_version": 3, "kind": state.escalated_to, "escalated_from": state.escalated_from,
            "escalate_reason": state.escalate_reason, "local_attempts": state.local_attempts,
            "routing": Routing(escalate_on_fail=False), "model": None})  # model lokal tidak berlaku di cloud

    async def _down_state(self, job: JobRequest, kind: str | None, route: Route | None) -> JobState | None:
        """State hand-off ke cloud bila backend rute ini tidak sehat selama `escalate.on_down_s`; None = jalur biasa."""
        esc = route.escalate if route is not None else None
        if (esc is None or esc.on_down_s is None or job.routing is None or not job.routing.escalate_on_fail
                or route.backend_id != self.s.backend_id):  # LLM_BASE_URL hanya mewakili BACKEND_ID gateway ini
            return None
        limit = time.monotonic() + esc.on_down_s
        async with httpx.AsyncClient(timeout=3) as http:
            while True:
                with contextlib.suppress(httpx.HTTPError):
                    if (await http.get(self.s.llm_base_url + self.s.llm_health_path)).status_code == 200:
                        return None
                if time.monotonic() >= limit:
                    break
                await asyncio.sleep(1)
        log.warning("backend lokal mati, job dikirim ke rute cloud",
                    extra={"job_id": job.job_id, "from_kind": kind, "to_kind": esc.to_kind})
        return JobState(status=JobStatus.QUEUED, worker_id="gateway", local_attempts=0, escalated_from=kind,
                        escalated_to=esc.to_kind, escalate_reason="local_down")

    async def submit(self, request: web.Request) -> web.Response:
        wait = self._wait_param(request)
        raw = await request.read()
        try:
            data = json.loads(raw)
        except ValueError:
            return web.json_response({"error": "body bukan JSON yang valid"}, status=400)
        if isinstance(data, dict):
            if not data.get("job_id"):
                data["job_id"] = uuid.uuid4().hex
            if "schema_version" not in data:
                if any(data.get(f) is not None for f in V3_FIELDS):
                    data["schema_version"] = 3
                elif any(data.get(f) is not None for f in V2_FIELDS):
                    data["schema_version"] = 2
            own = [f for f in WORKER_ONLY_FIELDS if data.get(f) is not None]
            if own:
                return web.json_response({"error": f"field {', '.join(own)} hanya diisi worker (eskalasi), "
                                                   "bukan klien"}, status=400)
        payload = json.dumps(data).encode()
        try:
            job = parse_job(payload, max_bytes=self.s.max_payload_bytes, max_tokens_cap=self.s.llm_max_tokens_cap,
                            embed_max_inputs=self.s.embed_max_inputs,
                            embed_max_input_chars=self.s.embed_max_input_chars)
        except InvalidJobError as exc:
            return web.json_response({"error": str(exc)}, status=400)
        try:
            subject, kind, route = self._route_for(job)
        except ValueError as exc:
            return web.json_response({"error": str(exc)}, status=400)
        client = request.get(CLIENT_KEY, ANONYMOUS_CLIENT)
        denied = self._policy_error(client, kind, route, job)
        if denied is not None:
            log.warning("job ditolak kebijakan", extra={"job_id": job.job_id, "client": client, "kind": kind})
            return web.json_response({"error": denied, "reason": "policy_violation"}, status=403)
        if job.schema_version >= 3:
            job = job.model_copy(update={"source_client": client})

        try:
            state, _ = await self.store.get(job.job_id)
            if state is None:
                queued = (await self._down_state(job, kind, route)
                          or JobState(status=JobStatus.QUEUED, worker_id="gateway"))
                try:
                    await self.store.claim(job.job_id, queued, None)
                    state = queued
                except ClaimConflictError:
                    state, _ = await self.store.get(job.job_id)
            if state is None or state.status == JobStatus.QUEUED:
                msg_id = f"job-{job.job_id}"
                handed = self._handed_off(job, state)
                if handed is not None:
                    # Job sudah dioper ke rute cloud (13.4 worker, 13.6 gateway): kirim ke rute cloud, bukan rute asal,
                    # agar lokal & cloud tidak berlomba setelah jendela dedup lewat.
                    subject, job = handed
                    msg_id = f"handoff-{job.job_id}"
                # Publish ulang aman: dedup JetStream (Nats-Msg-Id) + idempotency KV di worker.
                await self.js.publish(subject, job.model_dump_json(exclude_none=True).encode(),
                                      timeout=self.s.nats_publish_timeout,
                                      headers={"Nats-Msg-Id": msg_id})
                log.info("job diterima", extra={"job_id": job.job_id, "agent": job.metadata.get("agent"),
                                                "kind": job.kind, "subject": subject})
        except NATS_ERRORS as exc:
            log.warning("NATS tidak tersedia saat menerima job", extra={"job_id": job.job_id, "error": repr(exc)})
            return self._unavailable(job.job_id, "job belum tentu diterima")
        return await self._respond(job.job_id, wait)

    async def _load_ref(self, state: JobState | None) -> JobResult | None:
        """Hasil besar (tidak muat di KV): baca pesan hasil dari stream, verifikasi sha256. Gagal = None."""
        ref = state.result_ref if state is not None and state.result is None else None
        get_msg = getattr(self.js, "get_msg", None)
        if ref is None or ref.stream_seq is None or get_msg is None:
            return None
        try:
            msg = await get_msg(self.s.nats_stream, seq=ref.stream_seq)
            if hashlib.sha256(msg.data).hexdigest() != ref.sha256:
                log.warning("hasil di stream tidak cocok dengan result_ref", extra={"seq": ref.stream_seq})
                return None
            return JobResult.model_validate_json(msg.data)
        except Exception as exc:  # pesan sudah hilang (limit/TTL stream), NATS putus, dsb.
            log.warning("hasil besar tidak terbaca dari stream", extra={"seq": ref.stream_seq, "error": repr(exc)})
            return None

    @staticmethod
    def _unavailable(job_id: str, detail: str) -> web.Response:
        """503 eksplisit + job_id: aman diulang (idempotent per job_id)."""
        return web.json_response(
            {"job_id": job_id, "status": "unavailable", "error": f"NATS sementara tidak tersedia ({detail}); "
             "ulangi request dengan job_id yang sama"},
            status=503, headers={"Retry-After": "5"})

    async def cancel(self, request: web.Request) -> web.Response:
        """DELETE /v1/jobs/{id}[?reason=..&wait=..] (V4 8b, ADR 0001 §5).

        200 = sudah `cancelled`; 202 = pemilik masih menghentikan job (poll / `wait`); 409 = sudah selesai/gagal.
        """
        if not self.s.cancel_enabled:
            return web.json_response({"error": "cancel job dinonaktifkan (CANCEL_ENABLED=false)",
                                      "reason": "cancel_disabled"}, status=403)
        job_id = request.match_info["job_id"]
        if not re.fullmatch(JOB_ID_PATTERN, job_id):
            return web.json_response({"error": "job_id tidak valid"}, status=400)
        wait = self._wait_param(request)
        reason = (request.query.get("reason") or "dibatalkan lewat gateway").strip()[:200]
        client = request.get(CLIENT_KEY, ANONYMOUS_CLIENT)
        try:
            out = await request_cancel(self.store, job_id, reason=reason, by=client)
        except NATS_ERRORS as exc:
            log.warning("NATS tidak tersedia saat cancel", extra={"job_id": job_id, "error": repr(exc)})
            return self._unavailable(job_id, "cancel belum tentu tercatat")
        log.info("cancel job diminta", extra={"job_id": job_id, "client": client, "outcome": out.outcome,
                                              "reason": reason})  # log audit aksi tulis
        if out.signal:
            payload = json.dumps({"job_id": job_id, "reason": reason}).encode()
            try:
                await (self._nc or self.js).publish(self.s.nats_cancel_subject, payload)
            except Exception as exc:  # sinyal boleh hilang: worker tetap menemukannya di renew berikutnya
                log.warning("sinyal cancel gagal terkirim", extra={"job_id": job_id, "error": repr(exc)})
        if out.outcome == "conflict":
            return web.json_response(job_view(job_id, out.state), status=409)
        return await self._respond(job_id, wait if out.outcome == "cancelling" else 0.0)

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
        body = job_view(job_id, state, await self._load_ref(state))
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
    opts.update(auth_options(settings.nats_user, settings.nats_password, settings.nats_token))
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
    gw = Gateway(settings, JobStateStore(kv), js, health=lambda: nc.is_connected, nc=nc)
    runner = web.AppRunner(gw.app(), access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, settings.gateway_host, settings.gateway_port)
    await site.start()
    if not settings.gateway_api_key:
        log.warning("GATEWAY_API_KEY kosong: gateway tanpa autentikasi")
    table = settings.route_table
    log.info("gateway siap", extra={"port": settings.gateway_port, "subject": settings.nats_subject,
                                    "routes": sorted(table.routes) if table else None,
                                    "default_kind": settings.default_kind if table else None})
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
