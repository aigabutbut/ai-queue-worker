"""Registry instance worker di KV `AI_WORKERS` (key = WORKER_ID).

Dipakai untuk dua hal saja:
* keunikan `WORKER_ID`: instance kedua dengan ID yang sama dan masih hidup ditolak saat start;
* observabilitas (siapa jalan, subject/durable apa, berapa job in-flight), nanti dibaca Supervisor.

Registry TIDAK dipakai untuk memutuskan takeover job: itu cukup lewat lease + pagar CAS job (`processor.py`).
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

from nats.js.errors import KeyNotFoundError, KeyWrongLastSequenceError
from pydantic import BaseModel, Field, ValidationError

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
        self._kv = kv
        self._s = settings
        self._clock = clock
        self._sleep = sleep
        self.nonce = secrets.token_hex(8)
        self._started_at = utcnow()
        self._revision: int | None = None
        self.lost = False  # True = catatan kita diambil alih instance lain; berhenti memperbarui

    @property
    def key(self) -> str:
        return self._s.worker_id

    def _record(self, inflight: int) -> bytes:
        return WorkerRecord(
            worker_id=self._s.worker_id, instance_nonce=self.nonce, version=__version__,
            subject=self._s.nats_subject, durable=self._s.nats_durable, concurrency=self._s.worker_concurrency,
            backend_id=self._s.backend_id if self._s.slot_pool_enabled else None,
            inflight=inflight, started_at=self._started_at,
            lease_until=self._clock() + self._s.registry_lease_seconds,
        ).model_dump_json().encode()

    async def register(self) -> None:
        """Daftarkan instance ini. StartupError jika WORKER_ID yang sama dipakai instance lain yang hidup."""
        try:
            self._revision = await self._kv.create(self.key, self._record(0))
            return
        except KeyWrongLastSequenceError:
            pass  # key sudah ada

        entry = await self._kv.get(self.key)
        if self._lease_active(entry.value):
            # Bisa instance yang crash (hostname sama, catatan basi) atau duplikat yang hidup:
            # tunggu satu periode, lalu lihat apakah ada yang memperbaruinya.
            await self._sleep(self._s.registry_interval)
            again = await self._kv.get(self.key)
            if again.revision != entry.revision:
                raise StartupError(
                    f"WORKER_ID {self.key!r} dipakai instance lain yang masih hidup; beri setiap instance "
                    "WORKER_ID unik")
            entry = again
        try:
            self._revision = await self._kv.update(self.key, self._record(0), last=entry.revision)
        except KeyWrongLastSequenceError as exc:
            raise StartupError(f"WORKER_ID {self.key!r} dipakai instance lain (registry berubah saat start)") \
                from exc
        log.info("catatan registry lama diambil alih (restart setelah crash?)", extra={"key": self.key})

    def _lease_active(self, raw: bytes | None) -> bool:
        if not raw:
            return False
        try:
            rec = WorkerRecord.model_validate_json(raw)
        except ValidationError:
            return False  # format asing/lama: anggap basi
        return rec.lease_until > self._clock()

    async def refresh(self, inflight: int) -> None:
        if self.lost or self._revision is None:
            return
        try:
            self._revision = await self._kv.update(self.key, self._record(inflight), last=self._revision)
        except KeyWrongLastSequenceError:
            self.lost = True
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
        if self.lost or self._revision is None:
            return
        try:
            await self._kv.delete(self.key, last=self._revision)
        except (KeyWrongLastSequenceError, KeyNotFoundError):
            pass  # sudah diambil alih / sudah hilang
        except Exception as exc:
            log.warning("gagal menghapus catatan registry; kedaluwarsa sendiri", extra={"error": repr(exc)})
        self._revision = None
