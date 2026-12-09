"""Koneksi NATS, stream/KV/consumer milik runner, loop fetch dengan backpressure, graceful shutdown."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import signal
from pathlib import Path

import httpx
import nats
from nats.aio.client import Client as NATS
from nats.js import JetStreamContext
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy, StorageType
from nats.js.errors import BucketNotFoundError, NotFoundError

from ai_common.events import ensure_events_stream
from ai_worker.alerter import GatusReporter
from ai_worker.dlq import DeadLetterPublisher
from ai_worker.natsauth import auth_options
from ai_worker.worker import covered

from . import metrics
from .config import RunnerSettings
from .executor import Executor
from .processor import RunProcessor, RunStateStore
from .sandbox import LABEL, cleanup_label

log = logging.getLogger(__name__)


class StartupError(RuntimeError):
    pass


class _NoAlerter:
    def record_failure(self, job_id: str | None, reason: str) -> None: ...
    def record_success(self) -> None: ...
    def notify(self, key: str, text: str, *, bypass_cooldown: bool = False) -> None: ...


class Runner:
    def __init__(self, settings: RunnerSettings) -> None:
        self.s = settings
        self.stop_event = asyncio.Event()
        self.nc: NATS | None = None
        self.js: JetStreamContext | None = None
        self._sub: JetStreamContext.PullSubscription | None = None
        self._inflight: set[asyncio.Task[None]] = set()
        self._aux: list[asyncio.Task[None]] = []
        self._http: httpx.AsyncClient | None = None
        self.alerter: GatusReporter | _NoAlerter = _NoAlerter()

    async def run(self) -> int:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, self._on_signal, sig)
        metrics.start_metrics_server(self.s.metrics_port)
        try:
            self.s.work_dir.mkdir(parents=True, exist_ok=True)
            await cleanup_label(self.s, LABEL)  # sisa container/jaringan dari crash sebelumnya
            await self._connect()
            assert self.js is not None
            await self._ensure_stream(self.js)
            kv = await self._ensure_kv(self.js)
            await self._ensure_output_streams(self.js)
            if self.s.events_enabled and self.s.events_create_stream:
                await ensure_events_stream(self.js, self.s.events_stream)
            self._sub = await self._subscribe(self.js)
            if self.s.gatus_enabled:
                self._http = httpx.AsyncClient(timeout=10.0)
                reporter = GatusReporter(self.s, client=self._http)  # type: ignore[arg-type]
                self.alerter = reporter
                self._aux.append(asyncio.create_task(reporter.run(self.stop_event), name="gatus-push"))
            processor = RunProcessor(
                self.s, store=RunStateStore(kv), js=self.js, executor=Executor(self.s),
                dlq=DeadLetterPublisher(self.js, self.s.nats_dlq_subject, self.s.nats_publish_timeout),
                alerter=self.alerter,
            )
            if self.s.cancel_enabled:
                await self._subscribe_cancel(processor)
            log.info("agent-runner siap", extra={"subject": self.s.nats_subject, "repos": sorted(self.s.repos),
                                                 "concurrency": self.s.concurrency})
            await self._consume_loop(processor)
            return 0
        except StartupError as exc:
            log.error("gagal start", extra={"error": str(exc)})
            return 1
        finally:
            await self._shutdown()

    def _on_signal(self, sig: signal.Signals) -> None:
        if self.stop_event.is_set():
            for t in list(self._inflight):
                t.cancel()
            return
        log.info("sinyal diterima, graceful shutdown dimulai", extra={"signal": sig.name})
        self.stop_event.set()

    async def _connect(self) -> None:
        connect = asyncio.create_task(nats.connect(
            servers=[u.strip() for u in self.s.nats_url.split(",")], name=f"agent-runner:{self.s.runner_id}",
            max_reconnect_attempts=-1, reconnect_time_wait=2,
            **auth_options(self.s.nats_user, self.s.nats_password, self.s.nats_token),
        ))
        stop = asyncio.create_task(self.stop_event.wait())
        done, _ = await asyncio.wait({connect, stop}, timeout=self.s.nats_connect_timeout,
                                     return_when=asyncio.FIRST_COMPLETED)
        stop.cancel()
        if connect not in done:
            connect.cancel()
            await asyncio.gather(connect, return_exceptions=True)
            raise StartupError(f"tidak bisa konek ke NATS {self.s.nats_url}")
        try:
            self.nc = connect.result()
        except Exception as exc:
            raise StartupError(f"tidak bisa konek ke NATS {self.s.nats_url}: {exc!r}") from exc
        self.js = self.nc.jetstream(timeout=self.s.nats_publish_timeout)

    async def _ensure_stream(self, js: JetStreamContext) -> None:
        """Stream AGENT_JOBS milik runner: dibuat bila belum ada, tidak pernah diubah bila sudah ada."""
        try:
            info = await js.stream_info(self.s.nats_stream)
        except NotFoundError:
            log.info("membuat stream runner", extra={"stream": self.s.nats_stream})
            info = await js.add_stream(name=self.s.nats_stream, subjects=self.s.nats_stream_subjects,
                                       storage=StorageType.FILE, duplicate_window=120)
        if not covered(self.s.nats_subject, info.config.subjects):
            raise StartupError(f"stream {self.s.nats_stream} tidak mencakup {self.s.nats_subject}")

    async def _ensure_output_streams(self, js: JetStreamContext) -> None:
        for subject in (self.s.nats_completed_subject, self.s.nats_dlq_subject):
            try:
                await js.find_stream_name_by_subject(subject)
            except NotFoundError:
                raise StartupError(f"tidak ada stream yang menangkap {subject}") from None

    async def _ensure_kv(self, js: JetStreamContext):
        try:
            return await js.key_value(self.s.nats_kv_bucket)
        except BucketNotFoundError:
            return await js.create_key_value(bucket=self.s.nats_kv_bucket, history=1, ttl=self.s.nats_kv_ttl_seconds,
                                             storage=StorageType.FILE, description="agent-runner job state")

    async def _subscribe(self, js: JetStreamContext) -> JetStreamContext.PullSubscription:
        config = ConsumerConfig(
            durable_name=self.s.nats_durable, ack_policy=AckPolicy.EXPLICIT, deliver_policy=DeliverPolicy.ALL,
            ack_wait=self.s.nats_ack_wait, max_deliver=self.s.nats_max_deliver,
            max_ack_pending=self.s.concurrency, filter_subject=self.s.nats_subject,
        )
        try:
            await js.add_consumer(self.s.nats_stream, config=config)
        except Exception as exc:
            raise StartupError(f"gagal membuat consumer {self.s.nats_durable}: {exc!r}") from exc
        return await js.pull_subscribe_bind(self.s.nats_durable, stream=self.s.nats_stream)

    async def _subscribe_cancel(self, processor: RunProcessor) -> None:
        """Sinyal cepat `ai.control.cancel` (core NATS, boleh hilang). Keputusan tetap dari KV (check_cancel)."""
        assert self.nc is not None
        checks: set[asyncio.Task[None]] = set()

        async def on_cancel(msg) -> None:
            try:
                job_id = json.loads(msg.data).get("job_id")
            except (ValueError, AttributeError):
                return
            if isinstance(job_id, str):
                task = asyncio.create_task(processor.check_cancel(job_id), name="cancel-check")
                checks.add(task)
                task.add_done_callback(checks.discard)

        await self.nc.subscribe(self.s.nats_cancel_subject, cb=on_cancel)
        log.info("mendengarkan sinyal cancel", extra={"subject": self.s.nats_cancel_subject})

    async def _consume_loop(self, processor: RunProcessor) -> None:
        streak = 0
        while not self.stop_event.is_set():
            self._touch_alive()
            free = self.s.concurrency - len(self._inflight)
            if free <= 0:
                await asyncio.wait(set(self._inflight), timeout=1.0, return_when=asyncio.FIRST_COMPLETED)
                continue
            try:
                assert self._sub is not None
                msgs = await self._sub.fetch(batch=free, timeout=2.0)
                streak = 0
            except TimeoutError:
                continue
            except Exception as exc:
                streak += 1
                delay = min(30.0, 2 ** min(streak, 5))
                log.warning("fetch gagal", extra={"error": repr(exc), "retry_in_s": delay})
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.stop_event.wait(), delay)
                continue
            for msg in msgs:
                task = asyncio.create_task(processor.handle(msg), name="run-job")
                self._inflight.add(task)
                task.add_done_callback(self._inflight.discard)

    def _touch_alive(self) -> None:
        with contextlib.suppress(OSError):
            Path(self.s.alive_file).touch()

    async def _shutdown(self) -> None:
        self.stop_event.set()
        if self._inflight:
            _, pending = await asyncio.wait(set(self._inflight), timeout=self.s.shutdown_timeout)
            for t in pending:
                t.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        for t in self._aux:
            t.cancel()
        await asyncio.gather(*self._aux, return_exceptions=True)
        if self._http is not None:
            await self._http.aclose()
        if self.nc is not None and not self.nc.is_closed:
            if self._sub is not None:
                with contextlib.suppress(Exception):
                    await self._sub.unsubscribe()
            try:
                await asyncio.wait_for(self.nc.drain(), 10)
            except Exception:
                with contextlib.suppress(Exception):
                    await self.nc.close()
        log.info("agent-runner berhenti")
