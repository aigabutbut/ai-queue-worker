"""Membaca keadaan armada dari NATS (+ /health backend). Setiap bagian dibaca terpisah: satu sumber gagal →
dicatat di `Snapshot.errors` (jadi alert `source_error`), bagian lain tetap terisi."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from collections.abc import Callable
from typing import Any

import httpx

from ai_worker.quota import CloudQuotaStore
from ai_worker.registry import WorkerRecord

from .config import SupervisorSettings
from .rules import BackendStat, ConsumerStat, QuotaStat, SlotStat, Snapshot, StreamStat

log = logging.getLogger(__name__)
SLOT_KEY = re.compile(r"^(?P<backend>[a-z0-9][a-z0-9-]{0,47})\.(?P<n>\d+)$")


async def kv_keys(js: Any, bucket: str) -> list[str]:
    """Daftar key lewat `STREAM.INFO` + filter subject: tanpa membuat consumer (kv.keys() butuh izin consumer)."""
    prefix = f"$KV.{bucket}."
    info = await js.stream_info(f"KV_{bucket}", subjects_filter=f"{prefix}>")
    return sorted(subj[len(prefix):] for subj in (info.state.subjects or {}))


async def kv_items(js: Any, bucket: str, kv: Any) -> dict[str, bytes]:
    """Semua key → nilai terbaru (key yang dihapus dilewati)."""
    keys = await kv_keys(js, bucket)
    out: dict[str, bytes] = {}
    for key in keys:
        try:
            entry = await kv.get(key)
        except Exception as exc:
            if type(exc).__name__ in ("KeyNotFoundError", "KeyDeletedError"):
                continue
            raise
        if entry is not None and entry.value:
            out[key] = entry.value
    return out


class NatsFleetSource:
    def __init__(self, settings: SupervisorSettings, js: Any, *, registry_kv: Any, slots_kv: Any,
                 quota_kv: Any, http: httpx.AsyncClient, clock: Callable[[], float] = time.time) -> None:
        self.s = settings
        self.js = js
        self.registry_kv = registry_kv
        self.slots_kv = slots_kv
        self.quota_kv = quota_kv
        self.http = http
        self.clock = clock
        self.routes = settings.route_table()
        self.backends = settings.backends()

    async def snapshot(self) -> Snapshot:
        errors: list[str] = []

        async def part(name: str, coro, default):
            try:
                return await asyncio.wait_for(coro, self.s.nats_timeout * 3)
            except Exception as exc:
                errors.append(f"{name}: {type(exc).__name__}")
                log.warning("gagal membaca sumber", extra={"source": name, "error": repr(exc)})
                return default

        at = self.clock()
        workers, consumers, dlq, streams, slots, backends, quotas = await asyncio.gather(
            part("registry", self._workers(), []),
            part("consumers", self._consumers(), []),
            part("dlq", self._dlq(), None),
            part("streams", self._streams(), []),
            part("slots", self._slots(), []),
            part("backends", self._backends(), {}),
            part("quota", self._quotas(), []),
        )
        return Snapshot(at=at, routes=self.routes, workers=workers, consumers=consumers, dlq_messages=dlq,
                        streams=streams, slots=slots, backends=backends, quotas=quotas, errors=errors)

    async def _workers(self) -> list[WorkerRecord]:
        out = []
        if self.registry_kv is None:
            return []
        for key, raw in (await kv_items(self.js, self.s.nats_registry_bucket, self.registry_kv)).items():
            try:
                out.append(WorkerRecord.model_validate_json(raw))
            except ValueError:
                log.warning("catatan registry tidak terbaca", extra={"key": key})
        return out

    async def _consumers(self) -> list[ConsumerStat]:
        out = []
        for info in await self.js.consumers_info(self.s.nats_stream):
            subject = getattr(info.config, "filter_subject", None)
            kind = self.routes.kind_for_subject(subject) if self.routes and subject else None
            out.append(ConsumerStat(info.name, subject, kind, int(info.num_pending or 0),
                                    int(info.num_ack_pending or 0), int(info.num_redelivered or 0)))
        return out

    async def _dlq(self) -> int:
        info = await self.js.stream_info(self.s.nats_stream, subjects_filter=self.s.nats_dlq_subject)
        return int((info.state.subjects or {}).get(self.s.nats_dlq_subject, 0))

    async def _streams(self) -> list[StreamStat]:
        out = []
        for name in (self.s.events_stream, self.s.nats_stream):
            try:
                info = await self.js.stream_info(name)
            except Exception as exc:
                if type(exc).__name__ == "NotFoundError":
                    continue
                raise
            cfg = info.config
            out.append(StreamStat(name, int(info.state.bytes), int(cfg.max_bytes or -1), int(info.state.messages),
                                  int(cfg.max_msgs or -1)))
        return out

    async def _slots(self) -> list[SlotStat]:
        out = []
        if self.slots_kv is None:
            return []
        for key, raw in (await kv_items(self.js, self.s.nats_slots_bucket, self.slots_kv)).items():
            m = SLOT_KEY.match(key)
            if not m:
                continue
            try:
                data = json.loads(raw)
            except ValueError:
                continue
            if not data or not data.get("holder"):
                continue  # `{}` = slot kosong
            out.append(SlotStat(m["backend"], int(m["n"]), str(data["holder"]), data.get("job_id"),
                                float(data.get("lease_until") or 0)))
        return sorted(out, key=lambda sl: (sl.backend_id, sl.index))

    async def _backends(self) -> dict[str, BackendStat]:
        async def check(bid: str, url: str) -> BackendStat:
            try:
                resp = await self.http.get(url, timeout=self.s.backend_timeout)
            except httpx.HTTPError as exc:
                return BackendStat(bid, False, type(exc).__name__)
            return BackendStat(bid, resp.status_code == 200, "" if resp.status_code == 200
                               else f"HTTP {resp.status_code}")

        results = await asyncio.gather(*(check(bid, b.url.rstrip("/") + b.health_path)
                                         for bid, b in self.backends.items()))
        return {r.backend_id: r for r in results}

    async def _quotas(self) -> list[QuotaStat]:
        if self.routes is None or self.quota_kv is None:
            return []
        store = CloudQuotaStore(self.quota_kv, self.s.quota_tz)
        out = []
        for kind, route in self.routes.routes.items():
            if route.cloud_quota is None:
                continue
            usage = await store.usage(kind)
            out.append(QuotaStat(kind, int(usage["used"]), route.cloud_quota.per_day))
        return out
