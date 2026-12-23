"""Siklus hidup satu pesan JetStream: validasi → idempotency → inference → hasil → ack/nak/term.

Aturan:
* ack hanya setelah hasil tersimpan durabel (KV `completed` + semua sink sukses).
* DLQ: publish (tunggu PubAck) → KV `failed` → term. Publish gagal → nak, tidak pernah term.
* Retry HTTP (llm_attempt) terjadi di dalam satu delivery; retry delivery (attempts di KV)
  lewat nak(delay) dan dibatasi MAX_PROCESSING_ATTEMPTS.
* Pagar: setelah klaim, SETIAP tulis status (renew lease, retry_wait, completed, failed) memakai CAS
  terhadap revisi KV terakhir yang ditulis worker ini. CAS gagal = kepemilikan hilang (worker lain sudah
  mengambil alih): jangan tulis KV, jangan kirim ke sink, buang hasil, `nak` tanpa delay.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import random
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

from ai_common.events import EventPublisher

from . import metrics
from .alerter import MultiAlerter, TelegramAlerter
from .config import Settings
from .dlq import DeadLetterPublisher
from .errors import (
    ClaimConflictError,
    CloudQuotaExhaustedError,
    EscalationDueError,
    InvalidJobError,
    JobCancelledError,
    JobTimeoutError,
    LengthExhaustedError,
    LLMQueueTimeoutError,
    PermanentJobError,
    TransientLLMError,
)
from .gate import LLMGate
from .heartbeat import Heartbeat
from .llm_client import EmbeddingResponse, LLMResponse, Progress
from .log import bind, unbind
from .models import (
    JOB_ID_PATTERN,
    DeadLetter,
    JobRequest,
    JobResult,
    JobState,
    JobStatus,
    ResultRef,
    Routing,
    parse_job,
    utcnow,
)
from .quota import CloudQuotaStore, QuotaUnavailableError
from .routes import Route
from .sinks import ResultSink
from .slots import Slot, SlotPool
from .state import JobStateStore

log = logging.getLogger(__name__)

CANCEL_CLEANUP_TIMEOUT = 5.0
# Muat di KV (nilai maks. 1 MB) dan di payload job berikutnya (256 KB) walau isinya karakter multi-byte.
PARTIAL_MAX_CHARS = 40_000


class ChatBackend(Protocol):
    async def chat(self, job: JobRequest, progress: Progress | None = None) -> LLMResponse: ...
    async def embeddings(self, job: JobRequest) -> EmbeddingResponse: ...


class JsMsg(Protocol):
    data: bytes
    subject: str

    @property
    def metadata(self) -> Any: ...
    async def ack(self) -> None: ...
    async def nak(self, delay: float | None = None) -> None: ...
    async def term(self) -> None: ...
    async def in_progress(self) -> None: ...


@dataclass
class JobLease:
    """Kepemilikan job oleh worker ini: revisi KV terakhir yang ia tulis adalah token pagarnya."""

    job_id: str
    state: JobState  # state `processing` terakhir yang ditulis (dasar renew)
    revision: int
    fenced: bool = False  # True = revisi sudah berubah oleh pihak lain; jangan tulis apa pun lagi
    cancel_reason: str | None = None  # diisi saat KV menunjukkan `cancel_requested` untuk klaim ini (8b)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    progress: Progress = field(default_factory=Progress)  # jawaban yang sudah tertulis di percobaan ini

    def with_partial(self, state: JobState) -> JobState:
        """Simpan jawaban setengah jadi bersama status. Lebih dari batas: ekornya dibuang, model menulisnya lagi."""
        return state.model_copy(update={"partial": self.progress.text[:PARTIAL_MAX_CHARS] or None})


def _delivery_info(msg: JsMsg) -> tuple[int, int | None]:
    try:
        md = msg.metadata
        return int(md.num_delivered), int(md.sequence.stream)
    except Exception:
        return 1, None


class JobProcessor:
    def __init__(
        self,
        settings: Settings,
        *,
        store: JobStateStore,
        llm: ChatBackend,
        sink: ResultSink,
        dlq: DeadLetterPublisher,
        alerter: TelegramAlerter | MultiAlerter,
        llm_semaphore: asyncio.Semaphore | None = None,
        gate: LLMGate | None = None,
        slot_pool: SlotPool | None = None,
        quota: CloudQuotaStore | None = None,
        handoff_js: Any = None,
        events: EventPublisher | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._s = settings
        self._clock = clock
        self._store = store
        self._llm = llm
        self._sink = sink
        self._dlq = dlq
        self._alerter = alerter
        self._llm_sem = llm_semaphore or asyncio.Semaphore(settings.llm_max_concurrency)
        self.gate = gate or LLMGate()
        self._slots = slot_pool
        self._quota = quota
        self._handoff_js = handoff_js  # JetStream untuk publish hand-off eskalasi (13.4)
        self._active_jobs: set[str] = set()
        self._events = events or EventPublisher.disabled()
        self._running: dict[str, dict[str, Any]] = {}  # job_id → ctx handle (untuk sinyal cancel)

    @property
    def worker_id(self) -> str:
        return self._s.worker_id

    @property
    def active_job_ids(self) -> list[str]:
        return sorted(self._active_jobs)

    def _kind(self, job: JobRequest | None) -> str | None:
        return (job.kind if job is not None else None) or self._s.served_kind

    # ------------------------------------------------------------------ entry
    async def handle(self, msg: JsMsg, slot: Slot | None = None) -> None:
        """Dipanggil segera setelah pesan diterima; heartbeat aktif sejak detik pertama.

        `slot` (mode slot pool): slot backend yang sudah dipegang untuk pesan ini. Diperpanjang heartbeat dan
        SELALU dilepas di akhir (ack, nak, DLQ, timeout, cancel).
        """
        delivery_count, stream_seq = _delivery_info(msg)
        token = bind(delivery_count=delivery_count, stream_seq=stream_seq)
        metrics.ACTIVE_JOBS.inc()
        ctx: dict[str, Any] = {"job_id": None, "lease": None, "attempts": 0, "timeouts": 0, "slot": slot,
                               "job": None, "task": None, "cancel_reason": None}
        extra = [lambda: self._slots.renew(slot)] if slot is not None and self._slots is not None else None
        try:
            async with Heartbeat(msg, self._s.heartbeat_interval, on_beat=lambda: self._renew(ctx),
                                 extra_beats=extra):
                # Task terpisah: cancel atas permintaan membatalkan task ini saja; shutdown membatalkan handle
                # (dan task ini ikut batal), sehingga keduanya bisa dibedakan lewat `cancelling()`.
                inner = asyncio.create_task(self._process(msg, delivery_count, stream_seq, ctx))
                ctx["task"] = inner
                try:
                    await inner
                except asyncio.CancelledError:
                    current = asyncio.current_task()
                    if ctx["cancel_reason"] is not None and not (current and current.cancelling()):
                        raise JobCancelledError(ctx["cancel_reason"]) from None
                    raise
        except JobCancelledError as exc:
            await self._finish_cancel(msg, ctx, exc.reason)
        except asyncio.CancelledError:
            log.warning("pemrosesan dibatalkan (shutdown), job dikembalikan ke antrean")
            await self._on_cancel(msg, ctx)
            raise
        except Exception:
            log.exception("error tak terduga, pesan di-nak")
            await self._safe_nak(msg, self._s.nak_delay(max(1, ctx["attempts"])))
        finally:
            if ctx["job_id"]:
                self._active_jobs.discard(ctx["job_id"])
                if self._running.get(ctx["job_id"]) is ctx:
                    del self._running[ctx["job_id"]]
            if slot is not None and self._slots is not None:
                await self._slots.release(slot)
            metrics.ACTIVE_JOBS.dec()
            unbind(token)

    # ------------------------------------------------------------- pipeline
    async def _process(self, msg: JsMsg, delivery_count: int, stream_seq: int | None,
                       ctx: dict[str, Any]) -> None:
        # 1. Validasi payload.
        try:
            job = parse_job(msg.data, max_bytes=self._s.max_payload_bytes,
                            max_tokens_cap=self._s.llm_max_tokens_cap,
                            embed_max_inputs=self._s.embed_max_inputs,
                            embed_max_input_chars=self._s.embed_max_input_chars)
        except InvalidJobError as exc:
            log.warning("job tidak valid", extra={"error": str(exc)})
            metrics.JOBS_FAILED.labels("invalid_job").inc()
            await self._dead_letter(msg, None, "invalid_job", str(exc), 0, delivery_count, stream_seq)
            return

        bind(job_id=job.job_id)
        # 1b. Rute (V3): job ber-`kind` hanya untuk worker rute itu. Worker tanpa rute (tanpa WORKER_ROUTE dan
        # tanpa tabel rute yang cocok dengan NATS_SUBJECT) menerima kind apa pun, seperti v2.0.0.
        served = self._s.served_kind
        if job.kind is not None and served is not None and job.kind != served:
            log.warning("job untuk rute lain", extra={"kind": job.kind, "served_kind": served})
            metrics.JOBS_FAILED.labels("wrong_route").inc()
            await self._dead_letter(msg, job, "wrong_route", f"kind {job.kind!r} bukan rute worker ini ({served!r})",
                                    0, delivery_count, stream_seq)
            return
        # 1c. Kebijakan data (Langkah 13.1b): rute cloud hanya menerima job yang menyatakan data_class "normal".
        # Gateway sudah menolaknya (403); cek ini untuk produsen yang publish langsung ke NATS.
        route = self._s.route_table.get(served) if served is not None and self._s.route_table else None
        if route is not None and route.is_cloud and job.effective_data_class != "normal":
            log.warning("job sensitif ke rute cloud ditolak", extra={"kind": served,
                                                                     "data_class": job.effective_data_class})
            metrics.JOBS_FAILED.labels("policy_violation").inc()
            await self._dead_letter(msg, job, "policy_violation",
                                    f"rute cloud {served!r} hanya menerima job data_class 'normal' "
                                    f"(job: {job.effective_data_class!r})", 0, delivery_count, stream_seq)
            return
        if ctx["slot"] is not None:
            ctx["slot"].job_id = job.job_id
        if job.job_id in self._active_jobs:
            # Duplikat job_id sedang dikerjakan di worker ini.
            log.info("job_id yang sama sedang diproses, ditunda")
            await msg.nak(delay=self._s.nats_nak_delay_base)
            return
        ctx["job_id"] = job.job_id
        ctx["job"] = job
        self._active_jobs.add(job.job_id)
        self._running[job.job_id] = ctx

        # 2. Idempotency.
        state, revision = await self._store.get(job.job_id)
        if state is not None:
            if not state.status_known:
                # Status dari versi worker yang lebih baru (mis. `cancelled`): jangan disentuh.
                log.warning("status job tidak dikenal, job tidak disentuh", extra={"status": str(state.status)})
                await msg.nak(delay=self._s.nats_nak_delay_max)
                return
            if state.status == JobStatus.COMPLETED:
                await self._replay_completed(job, state)
                await msg.ack()
                metrics.JOBS_PROCESSED.labels("duplicate").inc()
                return
            if state.status == JobStatus.FAILED:
                log.info("job sudah gagal permanen sebelumnya, ack tanpa proses")
                await msg.ack()
                metrics.JOBS_PROCESSED.labels("duplicate").inc()
                return
            if state.status == JobStatus.CANCELLED:
                log.info("job sudah dibatalkan, ack tanpa proses")
                await msg.ack()
                metrics.JOBS_PROCESSED.labels("cancelled_skip").inc()
                return
            now = self._clock()
            if state.lease_active(now) and state.worker_id != self.worker_id:
                # Tunggu kira-kira sampai lease habis: pemilik yang hidup memperpanjangnya, pemilik yang mati
                # kehilangannya dalam ±JOB_LEASE_SECONDS, jadi hanya 1–2 delivery yang terpakai.
                delay = min(state.lease_until - now + random.uniform(0, 1), self._s.nats_nak_delay_max)
                log.info("job sedang diklaim worker lain", extra={"owner": state.worker_id, "retry_in_s": delay})
                await msg.nak(delay=delay)
                return

        if state is not None and state.status == JobStatus.PROCESSING and state.cancel_requested is not None:
            # Pemilik lama mati setelah cancel diminta: selesaikan cancel-nya, jangan jalankan job.
            done = state.model_copy(update={"status": JobStatus.CANCELLED, "worker_id": self.worker_id,
                                            "lease_until": 0.0, "updated_at": utcnow(),
                                            "error": f"cancelled: {state.cancel_requested.reason}"[:1000]})
            try:
                await self._store.claim(job.job_id, done, revision)
            except ClaimConflictError:
                await msg.nak(delay=self._s.nak_delay(1))
                return
            log.info("cancel dari pemilik yang mati diselesaikan, ack tanpa proses")
            await msg.ack()
            metrics.JOBS_PROCESSED.labels("cancelled").inc()
            await self._events.emit("cancelled", job_id=job.job_id, attempt=state.attempts, kind=self._kind(job),
                                    reason=state.cancel_requested.reason)
            return

        attempts = (state.attempts if state else 0) + 1
        timeouts = state.timeouts if state else 0
        claim = JobState(
            status=JobStatus.PROCESSING,
            worker_id=self.worker_id,
            attempts=attempts,
            timeouts=timeouts,
            lease_until=self._clock() + self._s.lease_seconds,
            partial=(state.partial if state else None) or job.resume_text,
        )
        try:
            revision = await self._store.claim(job.job_id, claim, revision)
        except ClaimConflictError:
            log.info("klaim job kalah (CAS), ditunda")
            await msg.nak(delay=self._s.nak_delay(1))
            return
        lease = JobLease(job.job_id, claim, revision, progress=Progress(claim.partial or ""))
        ctx.update(lease=lease, attempts=attempts, timeouts=timeouts)
        bind(attempt=attempts)
        log.info("job diklaim, mulai diproses")
        await self._events.emit("started", job_id=job.job_id, attempt=attempts, kind=self._kind(job),
                                escalated_from=job.escalated_from)

        # 3. Inference.
        started = time.monotonic()
        try:
            response = await self._infer(msg, job, lease, attempts, local_sem=ctx["slot"] is None)
            if response is None:
                return  # dioper ke rute cloud (13.4): pesan asli sudah di-ack / di-nak
        except LLMQueueTimeoutError as exc:
            # Bukan kegagalan job: kapasitas GPU penuh. Attempt tidak dihitung.
            log.warning("slot inference penuh, job ditunda", extra={"error": str(exc)})
            owned = await self._release(lease, attempts - 1, str(exc), timeouts)
            await msg.nak(delay=self._s.nak_delay(1) if owned else None)
            return
        except CloudQuotaExhaustedError as exc:
            log.error("kuota cloud harian habis, job ke DLQ", extra={"error": str(exc)})
            metrics.JOBS_FAILED.labels("cloud_quota_exhausted").inc()
            metrics.CLOUD_QUOTA_EXHAUSTED.labels(self._s.served_kind or "-").inc()
            await self._dead_letter(msg, job, "cloud_quota_exhausted", str(exc), attempts, delivery_count,
                                    stream_seq, lease)
            return
        except PermanentJobError as exc:
            log.error("job gagal permanen", extra={"error": str(exc)})
            metrics.JOBS_FAILED.labels("permanent").inc()
            self._alerter.record_failure(job.job_id, "permanent")
            await self._dead_letter(msg, job, "permanent_failure", str(exc), attempts, delivery_count,
                                    stream_seq, lease)
            return
        except (TransientLLMError, JobTimeoutError) as exc:
            is_timeout = isinstance(exc, JobTimeoutError)
            llama_down = isinstance(exc, TransientLLMError) and exc.unavailable
            if is_timeout and not llama_down:
                # Timeout saat llama.cpp restart / memuat ulang model bukan kesalahan job.
                llama_down = not await self._llama_healthy()
            if llama_down and delivery_count < self._s.nats_max_deliver:
                # llama.cpp mati / memuat model: bukan kesalahan job → tunda tanpa menghitung percobaan.
                self.gate.mark_down(str(exc))
                log.warning("llama.cpp tidak tersedia, job ditunda (tidak dihitung sebagai percobaan)",
                            extra={"error": str(exc)})
                owned = await self._release(lease, attempts - 1, str(exc), timeouts)
                await msg.nak(delay=self._s.llm_unavailable_nak_delay if owned else None)
                metrics.JOBS_PROCESSED.labels("deferred").inc()
                return
            reason = "timeout" if is_timeout else "llm_unavailable"
            error = str(exc)
            if is_timeout:
                timeouts += 1
                error = (f"{exc} (timeout ke-{timeouts}); kurangi params.max_tokens atau naikkan JOB_TIMEOUT "
                         "untuk model ini")
            metrics.JOBS_FAILED.labels(reason).inc()
            self._alerter.record_failure(job.job_id, reason)
            exhausted = (attempts >= self._s.max_processing_attempts
                         or delivery_count >= self._s.nats_max_deliver
                         or timeouts > self._s.job_timeout_max_retries)
            if exhausted:
                log.error("percobaan habis, job ke DLQ", extra={"error": error})
                await self._dead_letter(msg, job, f"retries_exhausted:{reason}", error, attempts,
                                        delivery_count, stream_seq, lease)
            else:
                delay = self._s.nak_delay(attempts)
                log.warning("job gagal sementara, nak", extra={"error": error, "retry_in_s": delay})
                owned = await self._release(lease, attempts, error, timeouts)
                await msg.nak(delay=delay if owned else None)
                metrics.JOBS_PROCESSED.labels("retried").inc()
                await self._events.emit("retry", job_id=job.job_id, attempt=attempts, kind=self._kind(job),
                                        reason=reason)
            return

        # 4. Hasil durabel → ack.
        common = dict(job_id=job.job_id, model=response.model, usage=response.usage, attempt=attempts,
                      llm_attempts=response.attempts, duration_ms=int((time.monotonic() - started) * 1000),
                      worker_id=self.worker_id, metadata=job.metadata, source_client=job.source_client,
                      escalated_from=job.escalated_from, escalate_reason=job.escalate_reason,
                      local_attempts=job.local_attempts)
        if isinstance(response, EmbeddingResponse):
            result = JobResult(schema_version=2, output="", output_type="embedding", embedding=response.vectors,
                               dim=response.dim, **common)
        else:
            result = JobResult(output=response.content, finish_reason=response.finish_reason, **common)
        state = self._completed_state(result, attempts)
        if state.result_stored:
            # Muat di KV (urutan v1): KV CAS = titik commit, worker yang sudah dipagari tidak mengirim apa pun.
            if not await self._write_fenced(lease, state, "completed"):
                # Worker lain sudah memegang job: hasil ini dibuang, pemilik baru yang menyelesaikan.
                await msg.nak(delay=None)
                return
            await self._sink.deliver(result)
        else:
            # Tidak muat di KV: sink DULU (idempotent per job_id), lalu KV COMPLETED + referensi, lalu ack.
            # Kalau KV gagal setelah sink, redelivery menulis ulang ke sink → konsumen bisa menerima hasil
            # ganda (at-least-once), tetapi hasil tidak pernah hilang.
            if lease.fenced:
                await msg.nak(delay=None)
                return
            where = await self._sink.deliver(result) or {}
            raw = result.model_dump_json().encode()
            state = state.model_copy(update={"result_ref": ResultRef(
                file=where.get("file"), subject=where.get("subject"), stream_seq=where.get("stream_seq"),
                size=len(raw), sha256=hashlib.sha256(raw).hexdigest())})
            if not await self._write_fenced(lease, state, "completed"):
                await msg.nak(delay=None)
                return
        await msg.ack()
        metrics.JOBS_PROCESSED.labels("completed").inc()
        self._alerter.record_success()
        await self._events.emit("completed", job_id=job.job_id, attempt=attempts, kind=self._kind(job),
                                duration_ms=result.duration_ms, model=result.model,
                                escalated_from=job.escalated_from)
        log.info("job selesai", extra={"duration_ms": result.duration_ms, "llm_attempts": result.llm_attempts})

    async def _run_inference(self, job: JobRequest, progress: Progress, *, local_sem: bool = True,
                             escalate_after: float | None = None) -> LLMResponse | EmbeddingResponse:
        """`local_sem=False` (mode slot pool): slot backend sudah dipegang, jangan antre semaphore lokal."""
        queued = time.monotonic()
        if not await self.gate.wait_available(self._s.llm_queue_timeout):
            raise LLMQueueTimeoutError(f"llama.cpp tidak tersedia > {self._s.llm_queue_timeout}s")
        if local_sem:
            try:
                async with asyncio.timeout(self._s.llm_queue_timeout):
                    await self._llm_sem.acquire()
            except TimeoutError as exc:
                raise LLMQueueTimeoutError(f"menunggu slot inference > {self._s.llm_queue_timeout}s") from exc
        try:
            await self._reserve_quota(job)
        except BaseException:
            if local_sem:
                self._llm_sem.release()
            raise
        metrics.QUEUE_WAIT.observe(time.monotonic() - queued)
        metrics.LLM_ACTIVE.inc()
        started = time.monotonic()
        try:
            # Eskalasi `on: timeout` (13.4): batas lokal = escalate.after_s (< JOB_TIMEOUT, divalidasi saat start).
            # Habis → task inference dibatalkan (koneksi HTTP ditutup; backend berhenti generate, F8).
            limit = escalate_after if escalate_after is not None else self._s.job_timeout
            try:
                async with asyncio.timeout(limit):
                    if job.is_embedding:
                        return await self._llm.embeddings(job)
                    return await self._llm.chat(job, progress)
            except TimeoutError as exc:
                if escalate_after is not None:
                    raise EscalationDueError(f"inference lokal melebihi escalate.after_s {escalate_after}s",
                                             after_s=escalate_after) from exc
                raise JobTimeoutError(f"inference melebihi JOB_TIMEOUT {self._s.job_timeout}s") from exc
        finally:
            metrics.LLM_LATENCY.observe(time.monotonic() - started)
            metrics.LLM_ACTIVE.dec()
            if local_sem:
                self._llm_sem.release()

    # ------------------------------------------------------------ eskalasi
    def _escalation(self, job: JobRequest, reason: str) -> tuple[str, str, Route] | None:
        """(from_kind, to_kind, rute tujuan) bila job ini boleh dioper karena `reason`; selain itu None."""
        if self._handoff_js is None or job.routing is None or not job.routing.escalate_on_fail:
            return None
        if job.effective_data_class != "normal":
            return None  # job sensitif tidak pernah ke cloud (juga ditolak parse_job)
        served, table = self._s.served_kind, self._s.route_table
        route = table.get(served) if served is not None and table else None
        if route is None or route.escalate is None or route.is_cloud or reason not in route.escalate.on:
            return None
        target = table.get(route.escalate.to_kind)
        if target is None or not target.is_cloud or not target.subject.startswith("jobs.ai.cloud."):
            log.error("tujuan eskalasi bukan rute cloud, hand-off dibatalkan",
                      extra={"to_kind": route.escalate.to_kind})
            return None
        return served, route.escalate.to_kind, target

    async def _infer(self, msg: JsMsg, job: JobRequest, lease: JobLease, attempts: int, *,
                     local_sem: bool) -> LLMResponse | EmbeddingResponse | None:
        """Inference lokal; None = job sudah dioper ke cloud (atau pesan sudah di-nak karena hand-off gagal).

        Eskalasi yang tidak bisa dijalankan (kuota habis, llama.cpp tidak sehat, KV kuota mati) melempar error
        asli sehingga job mengikuti perilaku lama (retry lokal / DLQ).
        """
        esc_timeout = self._escalation(job, "timeout")
        after = self._route_escalate_after() if esc_timeout else None
        try:
            return await self._run_inference(job, lease.progress, local_sem=local_sem, escalate_after=after)
        except EscalationDueError as exc:
            reason = "timeout"
            fallback: Exception = JobTimeoutError(f"{exc} (eskalasi tidak dijalankan)")
            if not await self._llama_healthy():
                raise fallback from exc  # llama.cpp down: bukan alasan eskalasi (13.6) → jalur ditunda lama
        except LengthExhaustedError as exc:
            if self._escalation(job, "length") is None:
                raise
            reason, fallback = "length", exc
        if await self._hand_off(msg, job, lease, attempts, reason):
            return None
        raise fallback

    def _route_escalate_after(self) -> float | None:
        table, served = self._s.route_table, self._s.served_kind
        route = table.get(served) if table and served else None
        return route.escalate.after_s if route is not None and route.escalate is not None else None

    async def _hand_off(self, msg: JsMsg, job: JobRequest, lease: JobLease, attempts: int, reason: str) -> bool:
        """Oper job ke rute cloud. True = pesan asli sudah ditangani (ack/nak); False = batal, pakai jalur lama.

        Urutan (blueprint r4 §8): kuota → CAS KV `queued` di bawah lease.lock (lalu lease dipagari agar heartbeat
        tidak menulis PROCESSING lagi) → publish salinan job (Nats-Msg-Id `handoff-<job_id>`) → ack.
        """
        esc = self._escalation(job, reason)
        if esc is None:
            return False
        from_kind, to_kind, target = esc
        if target.cloud_quota is not None:
            if self._quota is None:
                log.error("rute tujuan eskalasi ber-kuota tetapi KV kuota tidak tersedia", extra={"to_kind": to_kind})
                metrics.ESCALATION_SKIPPED.labels("quota_unavailable").inc()
                return False
            try:
                ok = await self._quota.reserve(to_kind, job.job_id, target.cloud_quota.per_day)
            except QuotaUnavailableError as exc:
                log.warning("KV kuota tidak terbaca, eskalasi batal", extra={"error": str(exc)})
                metrics.ESCALATION_SKIPPED.labels("quota_unavailable").inc()
                return False
            if not ok:
                log.warning("kuota cloud habis, eskalasi batal", extra={"to_kind": to_kind})
                metrics.ESCALATION_SKIPPED.labels("quota").inc()
                return False
        escalate_reason = f"local_{reason}"
        queued = JobState(status=JobStatus.QUEUED, worker_id="handoff", attempts=0, timeouts=0,
                          local_attempts=attempts, escalated_from=from_kind, escalated_to=to_kind,
                          escalate_reason=escalate_reason)
        async with lease.lock:
            if lease.fenced:
                await msg.nak(delay=None)
                return True
            try:
                lease.revision = await self._store.update(job.job_id, lease.with_partial(queued), lease.revision)
            except ClaimConflictError:
                if await self._detect_cancel(lease):
                    raise JobCancelledError(lease.cancel_reason or "-") from None
                self._mark_fenced(lease, "handoff")
                await msg.nak(delay=None)
                return True
            lease.fenced = True  # sudah bukan milik worker ini: heartbeat tidak boleh menulis PROCESSING lagi
        # `model` dibuang: nama model lokal (mis. qwen4-35b-a3b) tidak dikenal backend cloud (9router 403); rute cloud
        # memakai modelnya sendiri (LLM_MODEL / combo).
        copy = job.model_copy(update={"schema_version": 3, "kind": to_kind, "escalated_from": from_kind,
                                      "escalate_reason": escalate_reason, "local_attempts": attempts,
                                      "routing": Routing(escalate_on_fail=False), "model": None})
        try:
            await self._handoff_js.publish(target.subject, copy.model_dump_json(exclude_none=True).encode(),
                                           timeout=self._s.nats_publish_timeout,
                                           headers={"Nats-Msg-Id": f"handoff-{job.job_id}"})
        except Exception as exc:
            # KV `queued` bisa diklaim lagi worker lokal pada redelivery; reservasi kuota tidak dikembalikan.
            log.warning("publish hand-off gagal, pesan asli di-nak", extra={"error": repr(exc)})
            await msg.nak(delay=None)
            return True
        await msg.ack()
        metrics.ESCALATED.labels(from_kind, to_kind, escalate_reason).inc()
        metrics.JOBS_PROCESSED.labels("escalated").inc()
        await self._events.emit("escalated", job_id=job.job_id, attempt=attempts, kind=from_kind,
                                escalated_from=from_kind, to_kind=to_kind, reason=escalate_reason)
        log.info("job dioper ke rute cloud", extra={"from_kind": from_kind, "to_kind": to_kind,
                                                    "reason": escalate_reason, "local_attempts": attempts})
        return True

    # -------------------------------------------------------------- helpers
    async def _reserve_quota(self, job: JobRequest) -> None:
        """Kuota cloud (13.5): dipesan setelah klaim + gate, tepat sebelum panggilan backend.

        Job yang sudah dipesan hari ini (redelivery / hand-off) tidak menghitung ulang. KV tidak terbaca → job
        ditunda tanpa menghitung percobaan (fail closed: tidak memanggil cloud tanpa kuota tercatat).
        """
        served = self._s.served_kind
        table = self._s.route_table
        route = table.get(served) if served is not None and table else None
        if route is None or route.cloud_quota is None or self._quota is None:
            return
        try:
            ok = await self._quota.reserve(served, job.job_id, route.cloud_quota.per_day)
        except QuotaUnavailableError as exc:
            raise LLMQueueTimeoutError(str(exc)) from exc
        if not ok:
            raise CloudQuotaExhaustedError(
                f"kuota cloud {served!r} habis ({route.cloud_quota.per_day}/hari, zona {self._s.quota_tz})")
        await self._quota.mark_consumed(served, job.job_id)

    def _completed_state(self, result: JobResult, attempts: int) -> JobState:
        esc = dict(escalated_from=result.escalated_from, escalate_reason=result.escalate_reason,
                   local_attempts=result.local_attempts)
        state = JobState(status=JobStatus.COMPLETED, worker_id=self.worker_id, attempts=attempts,
                         result=result, result_stored=True, **esc)
        if len(state.model_dump_json()) > self._s.kv_max_result_bytes:
            log.info("hasil terlalu besar untuk KV: ditulis ke sink dulu, KV menyimpan referensinya")
            state = JobState(status=JobStatus.COMPLETED, worker_id=self.worker_id, attempts=attempts,
                             result_stored=False, **esc)
        return state

    async def _replay_completed(self, job: JobRequest, state: JobState) -> None:
        if state.result_stored and state.result is not None:
            log.info("job sudah selesai, kirim ulang hasil tersimpan (tanpa inference)")
            await self._sink.deliver(state.result)
        elif state.result_ref is not None:
            loader = getattr(self._sink, "load", None)
            result = await loader(state.result_ref) if loader is not None else None
            if result is None:
                log.error("job sudah selesai tetapi hasil di sink tidak bisa dibaca ulang, ack saja",
                          extra={"result_ref": state.result_ref.model_dump()})
                return
            log.info("job sudah selesai, kirim ulang hasil dari sink (tanpa inference)")
            await self._sink.deliver(result)
        else:
            log.warning("job sudah selesai tetapi hasil tidak tersimpan di KV, ack saja")

    async def _llama_healthy(self) -> bool:
        """Cek cepat /health setelah timeout: membedakan job yang memang lambat dari llama.cpp yang down."""
        if not self.gate.available:
            return False
        try:
            return await asyncio.wait_for(self._llm.health_check(), self._s.llm_connect_timeout + 1)
        except Exception:
            return False

    # ---------------------------------------------------------------- pagar
    async def _write_fenced(self, lease: JobLease, state: JobState, stage: str) -> bool:
        """Tulis `state` dengan CAS terhadap revisi milik worker ini. False = kepemilikan sudah hilang.

        Revisi yang berubah karena `cancel_requested` (8b) bukan kehilangan kepemilikan: JobCancelledError.
        Error lain (NATS putus, dsb.) diteruskan ke pemanggil.
        """
        async with lease.lock:
            if lease.fenced:
                return False
            if state.status != JobStatus.COMPLETED:
                state = lease.with_partial(state)
            try:
                lease.revision = await self._store.update(lease.job_id, state, lease.revision)
            except ClaimConflictError:
                if await self._detect_cancel(lease):
                    raise JobCancelledError(lease.cancel_reason or "-") from None
                self._mark_fenced(lease, stage)
                return False
            return True

    async def _detect_cancel(self, lease: JobLease) -> bool:
        """Baca ulang KV (pemanggil memegang lease.lock). True = cancel diminta untuk klaim ini; revisi diadopsi
        agar worker ini bisa menulis `cancelled`. Gagal baca = bukan cancel (jalur lama: dipagari)."""
        try:
            state, rev = await self._store.get(lease.job_id)
        except Exception as exc:
            log.warning("gagal membaca KV saat memeriksa cancel", extra={"error": repr(exc)})
            return False
        if state is None or rev is None:
            return False
        ours = (state.status == JobStatus.PROCESSING and state.worker_id == self.worker_id
                and state.attempts == lease.state.attempts and state.cancel_requested is not None)
        if not ours and state.status != JobStatus.CANCELLED:
            return False
        lease.revision = rev
        if ours:
            lease.state = state
        reason = state.cancel_requested.reason if state.cancel_requested else "cancelled"
        lease.cancel_reason = reason
        return True

    async def check_cancel(self, job_id: str) -> None:
        """Sinyal `ai.control.cancel` (boleh hilang/palsu): periksa KV; hentikan job hanya bila KV memintanya."""
        ctx = self._running.get(job_id)
        lease = ctx["lease"] if ctx else None
        if ctx is None or lease is None or lease.cancel_reason is not None:
            return
        async with lease.lock:
            if lease.fenced or not await self._detect_cancel(lease):
                return
        self._trigger_cancel(ctx)

    def _trigger_cancel(self, ctx: dict[str, Any]) -> None:
        lease: JobLease = ctx["lease"]
        if ctx["cancel_reason"] is not None:
            return
        ctx["cancel_reason"] = lease.cancel_reason or "-"
        log.info("cancel diminta, inference dihentikan", extra={"reason": ctx["cancel_reason"]})
        task = ctx.get("task")
        if task is not None and not task.done():
            task.cancel()

    async def _finish_cancel(self, msg: JsMsg, ctx: dict[str, Any], reason: str) -> None:
        """Cancel atas permintaan: KV `cancelled` (CAS revisi milik klaim ini) → term, TANPA nak dan TANPA DLQ
        (pengecualian disengaja dari "DLQ sebelum term", ADR 0001 §5). Slot backend ditahan sampai backend
        berhenti (`/slots`) atau CANCEL_SLOT_GRACE, kecuali LLM_CANCEL_VERIFIED."""
        lease: JobLease | None = ctx["lease"]
        job: JobRequest | None = ctx["job"]
        if lease is not None:
            done = JobState(status=JobStatus.CANCELLED, worker_id=self.worker_id, attempts=ctx["attempts"],
                            timeouts=ctx["timeouts"], error=f"cancelled: {reason}"[:1000],
                            cancel_requested=lease.state.cancel_requested)
            async with lease.lock:
                try:
                    lease.revision = await self._store.update(lease.job_id, lease.with_partial(done), lease.revision)
                except Exception as exc:  # lease kedaluwarsa sendiri; pembatal berikutnya menyelesaikannya
                    log.warning("gagal menulis status cancelled", extra={"error": repr(exc)})
                lease.fenced = True  # heartbeat tidak boleh menulis PROCESSING lagi
        try:
            await msg.term()
        except Exception as exc:
            log.warning("term gagal setelah cancel", extra={"error": repr(exc)})
        metrics.JOBS_PROCESSED.labels("cancelled").inc()
        log.info("job dibatalkan", extra={"reason": reason})
        await self._events.emit("cancelled", job_id=ctx["job_id"], attempt=ctx["attempts"], kind=self._kind(job),
                                reason=reason)
        if ctx["slot"] is not None and not self._s.llm_cancel_verified:
            await self._wait_backend_idle()

    async def _wait_backend_idle(self, poll: float = 1.0) -> None:
        """Tunggu sampai backend tidak memproses apa pun (`GET /slots`) atau CANCEL_SLOT_GRACE habis."""
        deadline = time.monotonic() + self._s.cancel_slot_grace
        probe = getattr(self._llm, "processing_slots", None)
        while time.monotonic() < deadline:
            busy = None
            if probe is not None:
                try:
                    busy = await probe()
                except Exception:
                    busy = None
            if busy == 0:
                return
            await asyncio.sleep(min(poll, max(0.0, deadline - time.monotonic())))

    def _mark_fenced(self, lease: JobLease, stage: str) -> None:
        lease.fenced = True
        metrics.FENCED.labels(stage).inc()
        log.warning("kepemilikan job hilang (revisi KV berubah), tulis status & hasil dibuang",
                    extra={"stage": stage})

    async def _renew(self, ctx: dict[str, Any]) -> None:
        """Dipanggil heartbeat: perpanjang `lease_until` (CAS). NATS putus → dicoba lagi detak berikutnya.
        Revisi berubah karena `cancel_requested` → hentikan job (8b)."""
        lease: JobLease | None = ctx["lease"]
        if lease is None or lease.fenced or ctx["cancel_reason"] is not None:
            return
        renewed = lease.state.model_copy(update={"lease_until": self._clock() + self._s.lease_seconds,
                                                 "updated_at": utcnow()})
        try:
            if await self._write_fenced(lease, renewed, "renew"):
                lease.state = renewed
        except JobCancelledError:
            self._trigger_cancel(ctx)
        except Exception as exc:
            log.warning("gagal memperpanjang lease KV, dicoba lagi", extra={"error": repr(exc)})

    async def _release(self, lease: JobLease, attempts: int, error: str, timeouts: int = 0) -> bool:
        """Lepas lease agar redelivery (worker mana pun) bisa langsung mengklaim.

        Return False jika kepemilikan sudah hilang (pemanggil lalu `nak` tanpa delay).
        """
        try:
            return await self._write_fenced(
                lease,
                JobState(status=JobStatus.RETRY_WAIT, worker_id=self.worker_id, attempts=max(0, attempts),
                         timeouts=timeouts, error=error[:1000]),
                "retry_wait")
        except JobCancelledError:
            raise
        except Exception as exc:  # lease akan kedaluwarsa sendiri
            log.warning("gagal melepas lease KV", extra={"error": repr(exc)})
            return True

    async def _dead_letter(self, msg: JsMsg, job: JobRequest | None, reason: str, error: str,
                           attempts: int, delivery_count: int, stream_seq: int | None,
                           lease: JobLease | None = None) -> None:
        if lease is not None and lease.fenced:
            # Sudah diketahui bukan pemilik lagi: jangan terbitkan DLQ untuk job milik worker lain.
            await msg.nak(delay=None)
            return
        job_id = job.job_id if job else _raw_job_id(msg.data)  # payload invalid: job_id bila masih terbaca
        letter = DeadLetter(
            job_id=job_id,
            reason=reason,
            error=error[:2000],
            attempts=attempts,
            delivery_count=delivery_count,
            worker_id=self.worker_id,
            original_subject=msg.subject,
            stream_sequence=stream_seq,
            original_payload=msg.data[: self._s.max_payload_bytes].decode("utf-8", errors="replace"),
            escalated_from=job.escalated_from if job else None,
            escalate_reason=job.escalate_reason if job else None,
            local_attempts=job.local_attempts if job else None,
        )
        try:
            await self._dlq.publish(letter)
        except Exception as exc:
            log.error("publish DLQ gagal, pesan TIDAK di-term", extra={"error": repr(exc)})
            self._alerter.notify("dlq_publish_failed", f"❗ Publish DLQ gagal untuk job={letter.job_id}: {exc!r}")
            await msg.nak(delay=self._s.nak_delay(max(1, attempts)))
            return
        if lease is not None:
            failed = JobState(status=JobStatus.FAILED, worker_id=self.worker_id, attempts=attempts,
                              error=f"{reason}: {error}"[:1000])
            try:
                # Pagar gagal di sini tetap di-term: DLQ sudah terbit (sama seperti v1).
                try:
                    await self._write_fenced(lease, failed, "failed")
                except JobCancelledError:  # cancel kalah oleh kegagalan yang sudah ke DLQ: tetap FAILED
                    await self._write_fenced(lease, failed, "failed")
            except Exception as exc:  # DLQ sudah aman; status KV hanya optimisasi
                log.warning("gagal menulis status failed ke KV", extra={"error": repr(exc)})
        else:
            await self._fail_unclaimed(job_id, reason, error, attempts)
        await msg.term()
        metrics.JOBS_PROCESSED.labels("dead_lettered").inc()
        await self._events.emit("failed", job_id=job_id, attempt=attempts, kind=self._kind(job), reason=reason,
                                escalated_from=job.escalated_from if job else None)
        log.warning("job dipindahkan ke DLQ", extra={"reason": reason})

    async def _fail_unclaimed(self, job_id: str | None, reason: str, error: str, attempts: int) -> None:
        """Job ditolak sebelum diklaim (invalid_job, wrong_route, policy_violation): tandai `failed` di KV.

        Hanya status `queued` (ditulis gateway) yang diganti, dengan CAS: status milik worker lain (processing,
        completed, ...) tidak pernah ditimpa, dan job tanpa status tidak dibuatkan. Tanpa ini gateway terus
        melaporkan `queued` sampai klien timeout padahal job sudah pasti di DLQ. Best-effort: DLQ sudah terbit.
        """
        if job_id is None:
            return
        try:
            state, revision = await self._store.get(job_id)
            if state is None or revision is None or state.status != JobStatus.QUEUED:
                return
            await self._store.update(job_id, JobState(status=JobStatus.FAILED, worker_id=self.worker_id,
                                                      attempts=attempts, error=f"{reason}: {error}"[:1000]),
                                     revision)
        except ClaimConflictError:
            log.info("status job berubah saat ditandai failed, dibiarkan", extra={"job_id": job_id})
        except Exception as exc:
            log.warning("gagal menulis status failed ke KV", extra={"error": repr(exc), "job_id": job_id})

    async def _on_cancel(self, msg: JsMsg, ctx: dict[str, Any]) -> None:
        async def cleanup() -> None:
            if ctx["lease"] is not None:
                # Attempt tidak dihitung: dibatalkan karena shutdown, bukan karena gagal.
                await self._release(ctx["lease"], ctx["attempts"] - 1, "dibatalkan saat shutdown",
                                    ctx["timeouts"])
            await self._safe_nak(msg, None)

        try:
            await asyncio.wait_for(cleanup(), CANCEL_CLEANUP_TIMEOUT)
        except Exception as exc:
            log.warning("cleanup saat cancel gagal; pesan akan redeliver setelah ack_wait",
                        extra={"error": repr(exc)})

    @staticmethod
    async def _safe_nak(msg: JsMsg, delay: float | None) -> None:
        try:
            await msg.nak(delay=delay)
        except Exception as exc:
            log.warning("nak gagal; pesan akan redeliver setelah ack_wait", extra={"error": repr(exc)})


def _raw_job_id(data: bytes) -> str | None:
    """job_id dari payload yang gagal validasi, hanya bila berbentuk job_id sah (dipakai sebagai key KV)."""
    try:
        obj = json.loads(data)
    except (ValueError, UnicodeDecodeError):
        return None
    jid = obj.get("job_id") if isinstance(obj, dict) else None
    return jid if isinstance(jid, str) and re.fullmatch(JOB_ID_PATTERN, jid) else None
