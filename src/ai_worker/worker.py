"""Koneksi NATS, setup stream/consumer/KV, fetch loop dengan backpressure, graceful shutdown."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import logging
import random
import signal
from pathlib import Path
from typing import Any

import nats
from nats.aio.client import Client as NATS
from nats.js import JetStreamContext
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy, StorageType
from nats.js.errors import BucketNotFoundError, NotFoundError

from ai_common.events import EventPublisher, ensure_events_stream

from . import metrics
from .alerter import GatusReporter, build_alerter
from .config import Settings
from .dlq import DeadLetterPublisher
from .errors import StartupError
from .gate import LLMGate
from .llm_client import LlamaClient
from .natsauth import auth_options
from .processor import JobProcessor
from .quota import QUOTA_TTL_SECONDS, CloudQuotaStore
from .registry import InstanceRegistry
from .routes import Route
from .sinks import build_sink
from .slots import SlotPool
from .state import JobStateStore

log = logging.getLogger(__name__)


def subject_matches(pattern: str, subject: str) -> bool:
    """Wildcard NATS: `*` = satu token, `>` = satu atau lebih token di akhir."""
    p, s = pattern.split("."), subject.split(".")
    for i, tok in enumerate(p):
        if tok == ">":
            return len(s) > i
        if i >= len(s) or (tok != "*" and tok != s[i]):
            return False
    return len(p) == len(s)


def covered(subject: str, patterns: list[str] | None) -> bool:
    return any(subject_matches(p, subject) for p in patterns or [])


def merge_consumer_config(desired: ConsumerConfig,
                          existing: ConsumerConfig | None) -> tuple[ConsumerConfig, list[str]]:
    """Gabungkan config consumer milik instance ini dengan yang sudah ada di server.

    * `max_ack_pending` hanya naik (ratchet): beberapa instance berbagi satu durable, jadi instance
      dengan concurrency kecil tidak boleh mengecilkan kapasitas milik semua. Untuk menurunkan: hapus
      consumer secara manual.
    * Perbedaan `filter_subject` / `ack_wait` / `max_deliver` dilaporkan sebagai peringatan, lalu nilai
      instance ini tetap dipakai (perilaku v1: instance terakhir yang start menang).
    """
    if existing is None:
        return desired, []
    warnings = []
    for name in ("filter_subject", "ack_wait", "max_deliver"):
        mine, theirs = getattr(desired, name), getattr(existing, name)
        if theirs is not None and mine != theirs:
            warnings.append(f"{name}: server={theirs!r} instance={mine!r}")
    ack_pending = max(desired.max_ack_pending or 0, existing.max_ack_pending or 0) or None
    return dataclasses.replace(desired, max_ack_pending=ack_pending), warnings


class Worker:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.stop_event = asyncio.Event()
        self.nc: NATS | None = None
        self.js: JetStreamContext | None = None
        self._sub: JetStreamContext.PullSubscription | None = None
        self._inflight: set[asyncio.Task[None]] = set()
        self._aux_tasks: list[asyncio.Task[None]] = []
        self.llm = LlamaClient(settings)
        self.alerter = build_alerter(settings)
        self.gate = LLMGate()
        self.processor: JobProcessor | None = None
        self.registry: InstanceRegistry | None = None
        self.slot_pool: SlotPool | None = None
        self._fetch_errors = 0

    # ------------------------------------------------------------- lifecycle
    async def run(self) -> None:
        self.check_route()
        self._install_signal_handlers()
        metrics.set_info(self.s)
        metrics.start_metrics_server(self.s.metrics_port)
        try:
            await self._connect()
            assert self.js is not None
            await self._validate_stream(self.js)
            kv = await self._ensure_kv(self.js)
            if self.s.events_enabled and self.s.events_create_stream:
                await ensure_events_stream(self.js, self.s.events_stream)
            self.registry = InstanceRegistry(await self._ensure_registry_kv(self.js), self.s)
            await self.registry.register()
            self._sub = await self._subscribe(self.js)
            if self.s.slot_pool_enabled:
                self.slot_pool = SlotPool(await self._ensure_slots_kv(self.js), self.s)
                await self.slot_pool.init_capacity(await self._discover_slots())
            self.processor = JobProcessor(
                self.s,
                store=JobStateStore(kv),
                llm=self.llm,
                sink=build_sink(self.s, self.js),
                dlq=DeadLetterPublisher(self.js, self.s.nats_dlq_subject, self.s.nats_publish_timeout),
                alerter=self.alerter,
                gate=self.gate,
                slot_pool=self.slot_pool,
                quota=await self._quota_store(self.js),
                handoff_js=self.js if self._escalates() else None,
                events=EventPublisher(self.js, enabled=self.s.events_enabled, source="ai_worker",
                                      worker_id=self.s.worker_id, backend_id=self.s.backend_id,
                                      timeout=min(2.0, self.s.nats_publish_timeout)),
            )
            self._aux_tasks.append(asyncio.create_task(self._health_loop(), name="llm-health"))
            self._aux_tasks.append(asyncio.create_task(
                self.registry.run(self.stop_event, lambda: len(self._inflight), self._registry_details),
                name="registry"))
            for reporter in self.alerter.alerters:
                if isinstance(reporter, GatusReporter):
                    self._aux_tasks.append(asyncio.create_task(reporter.run(self.stop_event), name="gatus-push"))
            await self._subscribe_advisories()
            if self.s.cancel_enabled:
                await self._subscribe_cancel()
            log.info("worker siap", extra={
                "subject": self.s.nats_subject, "durable": self.s.nats_durable,
                "worker_concurrency": self.s.worker_concurrency,
                "llm_max_concurrency": self.s.llm_max_concurrency, "output_mode": self.s.output_mode.value,
                "slot_pool": self.slot_pool is not None, "backend_id": self.s.backend_id,
                "backend_slots": self.slot_pool.capacity if self.slot_pool else None,
            })
            await self._consume_loop()
        finally:
            await self._shutdown()

    def _install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, self._on_signal, sig)

    def _on_signal(self, sig: signal.Signals) -> None:
        if self.stop_event.is_set():
            log.warning("sinyal kedua diterima, membatalkan job yang tersisa", extra={"signal": sig.name})
            for t in list(self._inflight):
                t.cancel()
            return
        log.info("sinyal diterima, graceful shutdown dimulai", extra={"signal": sig.name})
        self.stop_event.set()

    # ------------------------------------------------------------------ NATS
    async def _connect(self) -> None:
        async def on_disconnect() -> None:
            log.warning("terputus dari NATS")

        async def on_reconnect() -> None:
            log.info("tersambung kembali ke NATS")

        async def on_error(exc: Exception) -> None:
            log.warning("error koneksi NATS", extra={"error": repr(exc)})

        opts: dict = {
            "servers": [u.strip() for u in self.s.nats_url.split(",")],
            "name": f"ai-queue-worker:{self.s.worker_id}",
            "max_reconnect_attempts": -1,
            "reconnect_time_wait": 2,
            "disconnected_cb": on_disconnect,
            "reconnected_cb": on_reconnect,
            "error_cb": on_error,
        }
        opts.update(auth_options(self.s.nats_user, self.s.nats_password, self.s.nats_token))
        # nats-py mengulang koneksi awal tanpa batas (max_reconnect_attempts=-1), jadi batasi dengan
        # NATS_CONNECT_TIMEOUT dan hentikan segera jika SIGTERM/SIGINT datang sebelum terhubung.
        connect_task = asyncio.create_task(nats.connect(**opts))
        stop_task = asyncio.create_task(self.stop_event.wait())
        done, _ = await asyncio.wait({connect_task, stop_task}, timeout=self.s.nats_connect_timeout,
                                     return_when=asyncio.FIRST_COMPLETED)
        stop_task.cancel()
        if connect_task not in done:
            connect_task.cancel()
            await asyncio.gather(connect_task, return_exceptions=True)
            reason = "shutdown diminta" if self.stop_event.is_set() else f"> {self.s.nats_connect_timeout}s"
            raise StartupError(f"tidak bisa konek ke NATS {self.s.nats_url} ({reason})")
        try:
            self.nc = connect_task.result()
        except Exception as exc:
            raise StartupError(f"tidak bisa konek ke NATS {self.s.nats_url}: {exc!r}") from exc
        self.js = self.nc.jetstream(timeout=self.s.nats_publish_timeout)
        log.info("terhubung ke NATS", extra={"server_version": str(self.nc.connected_server_version)})

    async def _validate_stream(self, js: JetStreamContext) -> None:
        """Tidak pernah mengubah stream yang sudah ada (milik service lain)."""
        try:
            info = await js.stream_info(self.s.nats_stream)
        except NotFoundError:
            if not self.s.nats_create_stream_if_missing:
                raise StartupError(
                    f"stream {self.s.nats_stream} tidak ada. Buat stream-nya, atau set "
                    "NATS_CREATE_STREAM_IF_MISSING=true (hanya untuk dev)."
                ) from None
            log.warning("stream tidak ada, membuat stream baru", extra={"stream": self.s.nats_stream})
            info = await js.add_stream(
                name=self.s.nats_stream,
                subjects=self.s.nats_stream_subjects,
                storage=StorageType.FILE,
                duplicate_window=120,
            )
        if not covered(self.s.nats_subject, info.config.subjects):
            raise StartupError(
                f"stream {self.s.nats_stream} tidak mencakup subject {self.s.nats_subject} "
                f"(subjects={info.config.subjects})"
            )
        if not self.s.nats_ensure_stream:
            return
        # Validasi lebih ketat: subject output harus ditangkap stream mana pun (agar PubAck ada).
        required = [self.s.nats_dlq_subject]
        if self.s.publishes_nats:
            required.append(self.s.nats_completed_subject)
        for subj in required:
            try:
                await js.find_stream_name_by_subject(subj)
            except NotFoundError:
                raise StartupError(f"tidak ada stream yang menangkap subject {subj}") from None
        if info.config.storage != StorageType.FILE:
            log.warning("stream bukan file storage; pesan bisa hilang saat NATS restart",
                        extra={"storage": str(info.config.storage)})
        log.info("validasi stream OK", extra={"stream": self.s.nats_stream})

    async def _ensure_kv(self, js: JetStreamContext):
        try:
            return await js.key_value(self.s.nats_kv_bucket)
        except BucketNotFoundError:
            log.info("membuat KV bucket status job", extra={"bucket": self.s.nats_kv_bucket})
            return await js.create_key_value(
                bucket=self.s.nats_kv_bucket,
                history=1,
                ttl=self.s.nats_kv_ttl_seconds,
                storage=StorageType.FILE,
                description="ai-queue-worker job state (idempotency)",
            )

    async def _ensure_registry_kv(self, js: JetStreamContext):
        try:
            return await js.key_value(self.s.nats_registry_bucket)
        except BucketNotFoundError:
            log.info("membuat KV bucket registry instance", extra={"bucket": self.s.nats_registry_bucket})
            return await js.create_key_value(
                bucket=self.s.nats_registry_bucket,
                history=1,
                ttl=24 * 3600,
                storage=StorageType.FILE,
                description="ai-queue-worker instance registry",
            )

    def _escalates(self) -> bool:
        """Rute worker ini punya `escalate` (13.4): processor butuh JetStream untuk publish hand-off."""
        served, table = self.s.served_kind, self.s.route_table
        route = table.get(served) if served is not None and table else None
        return route is not None and route.escalate is not None

    async def _quota_store(self, js: JetStreamContext) -> CloudQuotaStore | None:
        """KV kuota cloud hanya untuk worker yang melayani rute ber-`cloud_quota` (13.5)."""
        served = self.s.served_kind
        table = self.s.route_table
        route = table.get(served) if served is not None and table else None
        target = table.get(route.escalate.to_kind) if route is not None and route.escalate is not None else None
        # Worker cloud ber-kuota memesan untuk dirinya; worker lokal ber-`escalate` memesan untuk rute tujuan (13.4).
        quota_route = route if route is not None and route.cloud_quota is not None else target
        if quota_route is None or quota_route.cloud_quota is None:
            return None
        try:
            kv = await js.key_value(self.s.nats_quota_bucket)
        except BucketNotFoundError:
            log.info("membuat KV bucket kuota cloud", extra={"bucket": self.s.nats_quota_bucket})
            kv = await js.create_key_value(
                bucket=self.s.nats_quota_bucket,
                history=1,
                ttl=QUOTA_TTL_SECONDS,
                storage=StorageType.FILE,
                description="ai-queue-worker cloud quota reservations (per kind per day)",
            )
        kind = served if quota_route is route else route.escalate.to_kind  # type: ignore[union-attr]
        log.info("kuota cloud aktif", extra={"kind": kind, "per_day": quota_route.cloud_quota.per_day,
                                             "tz": self.s.quota_tz})
        return CloudQuotaStore(kv, self.s.quota_tz)

    async def _ensure_slots_kv(self, js: JetStreamContext):
        try:
            return await js.key_value(self.s.nats_slots_bucket)
        except BucketNotFoundError:
            log.info("membuat KV bucket slot backend", extra={"bucket": self.s.nats_slots_bucket})
            return await js.create_key_value(
                bucket=self.s.nats_slots_bucket,
                history=1,
                storage=StorageType.FILE,
                description="ai-queue-worker slot pool backend LLM",
            )

    def _registry_details(self) -> dict[str, Any]:
        return {"jobs": self.processor.active_job_ids if self.processor else [],
                "slots": self.slot_pool.held if self.slot_pool else 0}

    async def _discover_slots(self) -> int | None:
        found = await self.llm.discover_slots()
        if self.s.backend_id:
            metrics.BACKEND_SLOTS_DISCOVERED.labels(self.s.backend_id).set(found if found is not None else -1)
        return found

    def _consumer_config(self) -> ConsumerConfig:
        return ConsumerConfig(
            durable_name=self.s.nats_durable,
            ack_policy=AckPolicy.EXPLICIT,
            deliver_policy=DeliverPolicy.ALL,
            ack_wait=self.s.nats_ack_wait,
            max_deliver=self.s.nats_max_deliver,
            max_ack_pending=self.s.effective_max_ack_pending,
            filter_subject=self.s.nats_subject,
        )

    async def _subscribe(self, js: JetStreamContext) -> JetStreamContext.PullSubscription:
        try:
            existing = (await js.consumer_info(self.s.nats_stream, self.s.nats_durable)).config
        except NotFoundError:
            existing = None
        config, warnings = merge_consumer_config(self._consumer_config(), existing)
        for w in warnings:
            log.warning("config consumer berbeda dengan instance lain, nilai instance ini dipakai",
                        extra={"durable": self.s.nats_durable, "diff": w})
        try:
            # Create-or-update consumer durable (dipakai bersama oleh semua instance).
            await js.add_consumer(self.s.nats_stream, config=config)
        except Exception as exc:
            raise StartupError(f"gagal membuat/memperbarui consumer {self.s.nats_durable}: {exc!r}") from exc
        return await js.pull_subscribe_bind(self.s.nats_durable, stream=self.s.nats_stream)

    async def _resubscribe(self) -> None:
        assert self.js is not None
        try:
            await self.js.consumer_info(self.s.nats_stream, self.s.nats_durable)
        except NotFoundError:
            log.warning("consumer hilang, membuat ulang", extra={"durable": self.s.nats_durable})
            if self._sub is not None:
                with contextlib.suppress(Exception):
                    await self._sub.unsubscribe()
            self._sub = await self._subscribe(self.js)

    async def _subscribe_advisories(self) -> None:
        assert self.nc is not None
        subject = f"$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.{self.s.nats_stream}.{self.s.nats_durable}"

        async def on_advisory(msg) -> None:
            try:
                data = json.loads(msg.data)
            except ValueError:
                data = {}
            log.error("pesan mencapai NATS_MAX_DELIVER tanpa DLQ", extra={"advisory": data})
            self.alerter.notify("max_deliveries",
                                f"🚨 Pesan stream_seq={data.get('stream_seq')} mencapai batas delivery.")

        await self.nc.subscribe(subject, cb=on_advisory)

    async def _subscribe_cancel(self) -> None:
        """Sinyal cepat `ai.control.cancel` (core NATS, boleh hilang). Keputusan tetap dari KV (check_cancel)."""
        assert self.nc is not None

        async def on_cancel(msg) -> None:
            try:
                job_id = json.loads(msg.data).get("job_id")
            except (ValueError, AttributeError):
                return
            if isinstance(job_id, str) and self.processor is not None:
                task = asyncio.create_task(self.processor.check_cancel(job_id), name="cancel-check")
                self._aux_tasks.append(task)
                task.add_done_callback(lambda t: t in self._aux_tasks and self._aux_tasks.remove(t))

        await self.nc.subscribe(self.s.nats_cancel_subject, cb=on_cancel)
        log.info("mendengarkan sinyal cancel", extra={"subject": self.s.nats_cancel_subject})

    # ------------------------------------------------------------------ loop
    async def _consume_loop(self) -> None:
        if self.slot_pool is not None:
            await self._slot_consume_loop()
            return
        assert self.processor is not None
        error_streak = 0
        while not self.stop_event.is_set():
            self._touch_alive()
            if not self.gate.available:
                # llama.cpp tidak tersedia: jangan ambil pesan baru (tetap aman di stream).
                await self.gate.wait_available(1.0)
                continue
            free = self.s.worker_concurrency - len(self._inflight)
            if free <= 0:
                # Backpressure: jangan ambil pesan baru sampai ada slot kosong.
                await asyncio.wait(set(self._inflight), timeout=1.0, return_when=asyncio.FIRST_COMPLETED)
                continue
            try:
                assert self._sub is not None
                msgs = await self._sub.fetch(batch=free, timeout=self.s.nats_fetch_timeout)
                error_streak = 0
            except TimeoutError:  # nats.errors.TimeoutError turunan TimeoutError
                continue
            except Exception as exc:
                error_streak += 1
                delay = min(30.0, 2 ** min(error_streak, 5))
                log.warning("fetch gagal", extra={"error": repr(exc), "retry_in_s": delay})
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.stop_event.wait(), delay)
                if self.nc is not None and self.nc.is_connected:
                    with contextlib.suppress(Exception):
                        await self._resubscribe()
                continue
            for msg in msgs:
                task = asyncio.create_task(self.processor.handle(msg), name="job")
                self._inflight.add(task)
                task.add_done_callback(self._inflight.discard)

    # ------------------------------------------------------- mode slot pool
    async def _slot_consume_loop(self) -> None:
        """Satu lane per slot yang boleh dipegang instance ini (min(WORKER_CONCURRENCY, LLM_MAX_CONCURRENCY))."""
        lanes = [asyncio.create_task(self._slot_lane(), name=f"slot-lane-{i}")
                 for i in range(self.s.slots_per_instance)]
        try:
            while not self.stop_event.is_set():
                self._touch_alive()
                done, _ = await asyncio.wait(lanes, timeout=1.0)
                for t in done:
                    t.result()  # lane hanya selesai karena stop; exception = bug → worker keluar & restart
            await asyncio.gather(*lanes)
        finally:
            for t in lanes:
                t.cancel()
            await asyncio.gather(*lanes, return_exceptions=True)

    async def _slot_lane(self) -> None:
        """acquire slot → fetch(1) cepat → proses. Antrean kosong: lepas slot (fairness), tidur, ulangi."""
        assert self.slot_pool is not None and self.processor is not None
        pool = self.slot_pool
        while not self.stop_event.is_set():
            if not self.gate.available:
                await self.gate.wait_available(1.0)
                continue
            try:
                slot = await pool.acquire(stop=self.stop_event, has_work=self._has_backlog)
            except Exception as exc:
                await self._fetch_failed(exc, "acquire slot gagal")
                continue
            if slot is None:
                continue
            handed_off = False
            try:
                if self.stop_event.is_set() or not self.gate.available:
                    continue
                try:
                    assert self._sub is not None
                    msgs = await self._sub.fetch(batch=1, timeout=self.s.slot_fetch_timeout)
                    self._fetch_errors = 0
                except TimeoutError:
                    msgs = []
                except Exception as exc:
                    await pool.release(slot)
                    await self._fetch_failed(exc, "fetch gagal")
                    continue
                if not msgs:
                    await pool.release(slot)
                    await self._sleep_unless_stopped(self.s.slot_idle_backoff * (1 + random.random()))
                    continue
                task = asyncio.create_task(self.processor.handle(msgs[0], slot), name="job")
                handed_off = True  # processor yang melepas slot
                self._inflight.add(task)
                task.add_done_callback(self._inflight.discard)
                while not task.done() and not self.stop_event.is_set():
                    await asyncio.wait({task}, timeout=1.0)
                # Jeda singkat agar instance lain yang menunggu sempat mendapat slot.
                await self._sleep_unless_stopped(0.05 + random.uniform(0, 0.05))
            finally:
                if not handed_off:
                    await pool.release(slot)

    async def _has_backlog(self) -> bool:
        """Durable ini punya pesan yang belum dikirim ke instance mana pun? Gagal dicek = anggap tidak."""
        try:
            assert self._sub is not None
            return (await self._sub.consumer_info()).num_pending > 0
        except Exception:
            return False

    def check_route(self) -> None:
        """WORKER_ROUTE + tabel rute: subject (dan backend) worker harus sama dengan rute itu. Salah = gagal start."""
        route_name, table = self.s.worker_route, self.s.route_table
        if not route_name or table is None:
            if self.s.llm_provider == "cloud":
                raise StartupError("LLM_PROVIDER=cloud butuh WORKER_ROUTE dan tabel rute (ROUTES_JSON/ROUTES_FILE) "
                                   "agar kebijakan data rute cloud bisa ditegakkan")
            # Rute dari kecocokan NATS_SUBJECT tetap terikat aturan eskalasi (13.4 mengoper job dari rute ini).
            served = self.s.served_kind
            if served is not None and table is not None and (route := table.get(served)) is not None:
                self._check_escalation(served, route)
            return
        route = table.get(route_name)
        if route is None:
            raise StartupError(f"WORKER_ROUTE {route_name!r} tidak ada di tabel rute")
        if route.subject != self.s.nats_subject:
            raise StartupError(f"WORKER_ROUTE {route_name!r} memakai subject {route.subject!r}, tetapi "
                               f"NATS_SUBJECT={self.s.nats_subject!r}")
        if self.s.backend_id and route.backend_id != self.s.backend_id:
            raise StartupError(f"WORKER_ROUTE {route_name!r} memakai backend {route.backend_id!r}, tetapi "
                               f"BACKEND_ID={self.s.backend_id!r}")
        if route.provider != self.s.llm_provider:
            raise StartupError(f"WORKER_ROUTE {route_name!r} ber-provider {route.provider!r}, tetapi "
                               f"LLM_PROVIDER={self.s.llm_provider!r}")
        self._check_escalation(route_name, route)

    def _check_escalation(self, route_name: str, route: Route) -> None:
        esc = route.escalate
        if esc is not None:
            if esc.after_s >= self.s.job_timeout:
                raise StartupError(f"WORKER_ROUTE {route_name!r}: escalate.after_s ({esc.after_s:g}) harus < "
                                   f"JOB_TIMEOUT ({self.s.job_timeout:g})")
            if "timeout" in esc.on and not self.s.llm_cancel_verified:
                raise StartupError(f"WORKER_ROUTE {route_name!r}: escalate.on berisi 'timeout' butuh "
                                   "LLM_CANCEL_VERIFIED=true (backend terbukti berhenti generate saat klien memutus), "
                                   "agar GPU lokal tidak terus bekerja sementara cloud mengerjakan job yang sama")
            if esc.on_down_s is not None:
                log.warning("escalate.on_down_s belum aktif (Langkah 13.6), diabaikan",
                            extra={"route": route_name, "on_down_s": esc.on_down_s})

    async def _fetch_failed(self, exc: Exception, what: str) -> None:
        self._fetch_errors += 1
        delay = min(30.0, 2 ** min(self._fetch_errors, 5))
        log.warning(what, extra={"error": repr(exc), "retry_in_s": delay})
        await self._sleep_unless_stopped(delay)
        if self.nc is not None and self.nc.is_connected:
            with contextlib.suppress(Exception):
                await self._resubscribe()

    async def _sleep_unless_stopped(self, delay: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self.stop_event.wait(), delay)

    async def _health_loop(self) -> None:
        while not self.stop_event.is_set():
            healthy = await self.llm.health_check()
            if healthy:
                self.gate.mark_up()
            else:
                self.gate.mark_down("health check /health gagal")
            self.alerter.record_llm_health(healthy)
            if self.slot_pool is not None and healthy:
                await self._discover_slots()  # hanya metrik; kapasitas tetap dari key .cap
            # Saat llama.cpp turun, cek lebih sering agar pemrosesan cepat dilanjutkan.
            interval = self.s.llm_health_interval if healthy else self.s.llm_down_poll_interval
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop_event.wait(), interval)

    def _touch_alive(self) -> None:
        try:
            Path(self.s.alive_file).touch()
        except OSError:
            pass

    # -------------------------------------------------------------- shutdown
    async def _shutdown(self) -> None:
        self.stop_event.set()
        if self._inflight:
            log.info("menunggu job yang sedang berjalan", extra={"inflight": len(self._inflight),
                                                                 "timeout_s": self.s.shutdown_timeout})
            _, pending = await asyncio.wait(set(self._inflight), timeout=self.s.shutdown_timeout)
            if pending:
                log.warning("job belum selesai saat timeout, dibatalkan & dikembalikan ke antrean",
                            extra={"count": len(pending)})
                for t in pending:
                    t.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
        for t in self._aux_tasks:
            t.cancel()
        await asyncio.gather(*self._aux_tasks, return_exceptions=True)
        await self.alerter.aclose()
        await self.llm.aclose()
        if self.registry is not None and self.nc is not None and self.nc.is_connected:
            await self.registry.deregister()
        if self.nc is not None and not self.nc.is_closed:
            # nats-py: drain() menggantung sampai timeout bila pull subscription pernah fetch-timeout.
            # Semua job sudah selesai/di-nak di titik ini, jadi aman unsubscribe lebih dulu.
            if self._sub is not None:
                with contextlib.suppress(Exception):
                    await self._sub.unsubscribe()
            try:
                await asyncio.wait_for(self.nc.drain(), 10)
            except Exception as exc:
                log.warning("drain NATS gagal", extra={"error": repr(exc)})
                with contextlib.suppress(Exception):
                    await self.nc.close()
        log.info("worker berhenti")
