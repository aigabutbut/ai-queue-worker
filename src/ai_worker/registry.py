"""Registry instance worker di KV `AI_WORKERS` (key = WORKER_ID).

Dipakai untuk dua hal saja:
* keunikan `WORKER_ID`: instance kedua dengan ID yang sama dan masih hidup ditolak saat start;
* observabilitas (siapa jalan, subject/durable apa, berapa job in-flight), nanti dibaca Supervisor.

Registry TIDAK dipakai untuk memutuskan takeover job: itu cukup lewat lease + pagar CAS job (`processor.py`).
Lease catatan memakai helper bersama `ai_common.lease.KvLease` (Langkah 8a, ADR 0001).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import secrets
import time
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Protocol

from pydantic import BaseModel, Field, ValidationError

from ai_common.lease import KvLease, LeaseConflict

from . import __version__
from .config import Settings
from .errors import StartupError
from .models import utcnow

log = logging.getLogger(__name__)


class RegistryKV(Protocol):
    async def get(self, key: str): ...  # -> Entry(value, revision)
    async def create(self, key: str, value: bytes) -> int: ...
    async def update(self, key: str, value: bytes, last: int | None = None) -> int: ...
    async def delete(self, key: str, last: int | None = None) -> bool: ...


class WorkerRecord(BaseModel):
    worker_id: str
    instance_nonce: str
    version: str
    subject: str
    durable: str
    backend_id: str | None = None  # diisi saat SLOT_POOL_ENABLED
    concurrency: int
    inflight: int = 0
    started_at: datetime = Field(default_factory=utcnow)
    lease_until: float


class InstanceRegistry:
    def __init__(self, kv: RegistryKV, settings: Settings, *, clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
        self._s = settings
        self._clock = clock
        self.nonce = secrets.token_hex(8)
        self._started_at = utcnow()
        self._inflight = 0
        self._lease = KvLease(kv, settings.worker_id, ttl=settings.registry_lease_seconds,
                              make_value=self._record, read_expiry=self._expiry, clock=clock, sleep=sleep)

    @property
    def key(self) -> str:
        return self._s.worker_id

    @property
    def lost(self) -> bool:
        """True = catatan kita diambil alih instance lain; berhenti memperbarui."""
        return self._lease.lost

    def _record(self, lease_until: float) -> bytes:
        return WorkerRecord(
            worker_id=self._s.worker_id, instance_nonce=self.nonce, version=__version__,
            subject=self._s.nats_subject, durable=self._s.nats_durable, concurrency=self._s.worker_concurrency,
            backend_id=self._s.backend_id if self._s.slot_pool_enabled else None,
            inflight=self._inflight, started_at=self._started_at, lease_until=lease_until,
        ).model_dump_json().encode()

    @staticmethod
    def _expiry(raw: bytes) -> float | None:
        try:
            return WorkerRecord.model_validate_json(raw).lease_until
        except ValidationError:
            return None  # format asing/lama: anggap basi

    async def register(self) -> None:
        """Daftarkan instance ini. StartupError jika WORKER_ID yang sama dipakai instance lain yang hidup.

        Catatan yang masih hidup bisa milik instance yang crash (hostname sama, catatan basi) atau duplikat yang
        hidup: tunggu satu periode (`settle`), lalu ambil alih hanya bila tidak ada yang memperbaruinya."""
        self._inflight = 0
        try:
            outcome = await self._lease.acquire(settle=self._s.registry_interval)
        except LeaseConflict as exc:
            if exc.reason == "live":
                raise StartupError(
                    f"WORKER_ID {self.key!r} dipakai instance lain yang masih hidup; beri setiap instance "
                    "WORKER_ID unik") from None
            raise StartupError(f"WORKER_ID {self.key!r} dipakai instance lain (registry berubah saat start)") \
                from exc
        if outcome == "taken_over":
            log.info("catatan registry lama diambil alih (restart setelah crash?)", extra={"key": self.key})

    async def refresh(self, inflight: int) -> None:
        self._inflight = inflight
        if self._lease.lost or self._lease.revision is None:
            return
        if not await self._lease.renew():
            log.error("catatan registry WORKER_ID ini diambil alih instance lain; berhenti memperbarui",
                      extra={"key": self.key})

    async def run(self, stop_event: asyncio.Event, inflight: Callable[[], int]) -> None:
        while not stop_event.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), self._s.registry_interval)
            if stop_event.is_set():
                return
            try:
                await self.refresh(inflight())
            except Exception as exc:  # NATS putus sesaat: coba lagi di periode berikut
                log.warning("gagal memperbarui registry", extra={"error": repr(exc)})

    async def deregister(self) -> None:
        try:
            await self._lease.release()
        except Exception as exc:
            log.warning("gagal menghapus catatan registry; kedaluwarsa sendiri", extra={"error": repr(exc)})
