"""Siklus hidup satu pesan `jobs.agent.run` (kontrak sama dengan ai-queue-worker).

1. Validasi → tidak valid / repo tidak diizinkan → DLQ (publish → PubAck → KV failed → term).
2. KV `AGENT_JOB_STATE`: completed → kirim ulang hasil tersimpan + ack (tanpa menjalankan ulang);
   failed → ack; sedang dijalankan runner lain (lease aktif) → nak.
3. Klaim (CAS) → jalankan → simpan hasil di KV → publish `jobs.agent.completed` (PubAck) → ack.
4. InfraError → nak dengan jeda, sampai MAX_ATTEMPTS / delivery terakhir → DLQ.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import Any

from nats.js.errors import KeyWrongLastSequenceError

from ai_common.events import EventPublisher
from ai_worker.dlq import DeadLetterPublisher
from ai_worker.heartbeat import Heartbeat
from ai_worker.log import bind, unbind
from ai_worker.models import DeadLetter

from . import metrics
from .config import RunnerSettings
from .executor import Executor, UnknownRepo
from .models import InvalidRunJob, RunJob, RunResult, RunState, RunStatus, parse_run_job
from .sandbox import InfraError

log = logging.getLogger(__name__)
CANCEL_CLEANUP_TIMEOUT = 10.0


class ClaimConflict(Exception):
    pass


class RunStateStore:
    def __init__(self, kv: Any) -> None:
        self._kv = kv

    async def get(self, job_id: str) -> tuple[RunState | None, int | None]:
        try:
            entry = await self._kv.get(job_id)
        except Exception as exc:
            if type(exc).__name__ in ("KeyNotFoundError", "KeyDeletedError"):
                return None, None
            raise
        if entry is None or entry.value is None:
            return None, None
        return RunState.model_validate_json(entry.value), entry.revision

    async def claim(self, job_id: str, state: RunState, revision: int | None) -> int:
        data = state.model_dump_json().encode()
        try:
            if revision is None:
                return await self._kv.create(job_id, data)
            return await self._kv.update(job_id, data, last=revision)
        except KeyWrongLastSequenceError as exc:
            raise ClaimConflict(job_id) from exc
        except Exception as exc:
            conflict = type(exc).__name__ in ("KeyWrongLastSequenceError", "BadRequestError")
            if conflict or "wrong last sequence" in str(exc):
                raise ClaimConflict(job_id) from exc
            raise

    async def put(self, job_id: str, state: RunState) -> None:
        await self._kv.put(job_id, state.model_dump_json().encode())


def _delivery(msg: Any) -> tuple[int, int | None]:
    md = getattr(msg, "metadata", None)
    if md is None:
        return 1, None
    seq = getattr(getattr(md, "sequence", None), "stream", None)
    return int(getattr(md, "num_delivered", 1) or 1), seq


class RunProcessor:
    def __init__(self, settings: RunnerSettings, *, store: RunStateStore, js: Any, executor: Executor,
                 dlq: DeadLetterPublisher, alerter: Any, events: EventPublisher | None = None) -> None:
        self.s = settings
        self.store = store
        self.js = js
        self.executor = executor
        self.dlq = dlq
        self.alerter = alerter
        self.events = events or EventPublisher(js, enabled=settings.events_enabled, source="agent_runner",
                                               worker_id=settings.runner_id)

    async def handle(self, msg: Any) -> None:
        delivery, seq = _delivery(msg)
        token = bind(delivery_count=delivery, stream_seq=seq)
        ctx: dict[str, Any] = {"job_id": None, "claimed": False, "attempts": 0}
        metrics.ACTIVE.inc()
        try:
            async with Heartbeat(msg, self.s.heartbeat_interval):
                await self._process(msg, delivery, seq, ctx)
        except asyncio.CancelledError:
            log.warning("job dibatalkan (shutdown), dikembalikan ke antrean")
            await self._on_cancel(msg, ctx)
            raise
        except Exception:
            log.exception("error tak terduga, pesan di-nak")
            with contextlib.suppress(Exception):
                await msg.nak(delay=self.s.nats_nak_delay)
        finally:
            metrics.ACTIVE.dec()
            unbind(token)

    async def _process(self, msg: Any, delivery: int, seq: int | None, ctx: dict[str, Any]) -> None:
        try:
            job = parse_run_job(msg.data, max_patch_bytes=self.s.max_patch_bytes)
            self.executor.repo_spec(job)
        except (InvalidRunJob, UnknownRepo) as exc:
            log.warning("job runner tidak valid", extra={"error": str(exc)})
            metrics.JOBS.labels("invalid").inc()
            await self._dead_letter(msg, None if isinstance(exc, InvalidRunJob) else job, "invalid_job",
                                    str(exc), 0, delivery, seq)
            return

        bind(job_id=job.job_id, repo=job.repo, task=job.task)
        ctx["job_id"] = job.job_id
        state, revision = await self.store.get(job.job_id)
        if state is not None:
            if state.status == RunStatus.COMPLETED and state.result is not None:
                log.info("job sudah selesai, kirim ulang hasil tersimpan")
                await self._publish_result(state.result)
                await msg.ack()
                metrics.JOBS.labels("duplicate").inc()
                return
            if state.status == RunStatus.FAILED:
                await msg.ack()
                metrics.JOBS.labels("duplicate").inc()
                return
            if state.lease_active() and state.runner_id != self.s.runner_id:
                await msg.nak(delay=self.s.nats_nak_delay)
                return

        attempts = (state.attempts if state else 0) + 1
        try:
            await self.store.claim(job.job_id, RunState(status=RunStatus.RUNNING, runner_id=self.s.runner_id,
                                                        attempts=attempts,
                                                        lease_until=time.time() + self.s.lease_seconds), revision)
        except ClaimConflict:
            await msg.nak(delay=self.s.nats_nak_delay)
            return
        ctx.update(claimed=True, attempts=attempts)
        bind(attempt=attempts)
        await self.events.emit("started", job_id=job.job_id, attempt=attempts, kind=job.task)
        log.info("job runner dimulai", extra={"ref": job.ref, "has_patch": bool(job.patch)})

        try:
            result = await self.executor.run(job, attempts)
        except InfraError as exc:
            metrics.JOBS.labels("infra_error").inc()
            self.alerter.record_failure(job.job_id, "infra_error")
            if attempts >= self.s.max_attempts or delivery >= self.s.nats_max_deliver:
                log.error("kegagalan infra berulang, job ke DLQ", extra={"error": str(exc)})
                await self._dead_letter(msg, job, "infra_error", str(exc), attempts, delivery, seq)
            else:
                log.warning("kegagalan infra, job diulang", extra={"error": str(exc)})
                await self.store.put(job.job_id, RunState(status=RunStatus.RETRY_WAIT, runner_id=self.s.runner_id,
                                                          attempts=attempts, error=str(exc)[:1000]))
                await msg.nak(delay=self.s.nats_nak_delay)
                await self.events.emit("retry", job_id=job.job_id, attempt=attempts, kind=job.task,
                                       reason="infra_error")
            return

        await self.store.put(job.job_id, RunState(status=RunStatus.COMPLETED, runner_id=self.s.runner_id,
                                                  attempts=attempts, result=result))
        await self._publish_result(result)
        await msg.ack()
        self.alerter.record_success()
        metrics.JOBS.labels("passed" if result.passed else "failed_checks").inc()
        metrics.DURATION.observe(result.duration_ms / 1000)
        await self.events.emit("completed", job_id=job.job_id, attempt=attempts, kind=job.task,
                               duration_ms=result.duration_ms, reason=None if result.passed else "checks_failed")
        log.info("job runner selesai", extra={"passed": result.passed, "summary": result.summary,
                                              "duration_ms": result.duration_ms, "commit": result.commit})

    async def _publish_result(self, result: RunResult) -> None:
        await self.js.publish(self.s.nats_completed_subject, result.model_dump_json().encode(),
                              timeout=self.s.nats_publish_timeout,
                              headers={"Nats-Msg-Id": f"run-result-{result.job_id}"})

    async def _dead_letter(self, msg: Any, job: RunJob | None, reason: str, error: str, attempts: int,
                           delivery: int, seq: int | None) -> None:
        letter = DeadLetter(
            job_id=job.job_id if job else None, reason=reason, error=error[:2000], attempts=attempts,
            delivery_count=delivery, worker_id=self.s.runner_id, original_subject=msg.subject,
            stream_sequence=seq, original_payload=msg.data[:8192].decode("utf-8", errors="replace"),
        )
        try:
            await self.dlq.publish(letter)
        except Exception as exc:
            log.error("publish DLQ gagal, pesan TIDAK di-term", extra={"error": repr(exc)})
            self.alerter.notify("dlq_publish_failed", f"publish DLQ agent-runner gagal untuk job={letter.job_id}")
            await msg.nak(delay=self.s.nats_nak_delay)
            return
        if job is not None:
            with contextlib.suppress(Exception):
                await self.store.put(job.job_id, RunState(status=RunStatus.FAILED, runner_id=self.s.runner_id,
                                                          attempts=attempts, error=f"{reason}: {error}"[:1000]))
        await msg.term()
        metrics.JOBS.labels("dead_lettered").inc()
        await self.events.emit("failed", job_id=letter.job_id, attempt=attempts, kind=job.task if job else None,
                               reason=reason)

    async def _on_cancel(self, msg: Any, ctx: dict[str, Any]) -> None:
        async def cleanup() -> None:
            if ctx["claimed"] and ctx["job_id"]:
                await self.store.put(ctx["job_id"], RunState(status=RunStatus.RETRY_WAIT, runner_id=self.s.runner_id,
                                                             attempts=max(0, ctx["attempts"] - 1),
                                                             error="dibatalkan saat shutdown"))
            await msg.nak()

        with contextlib.suppress(Exception):
            await asyncio.wait_for(cleanup(), CANCEL_CLEANUP_TIMEOUT)
