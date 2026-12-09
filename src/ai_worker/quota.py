"""Kuota harian panggilan cloud (Langkah 13.5): reservasi konservatif lewat KV `AI_CLOUD_QUOTA` + CAS.

Key `<kind>.<YYYYMMDD>` (tanggal di zona `QUOTA_TZ`), nilai `{"used": n, "jobs": {job_id: "reserved"|"consumed"}}`.

* Kuota = batas **reservasi**, bukan hitungan panggilan aktual. Reservasi tidak pernah di-refund: PubAck yang hilang
  atau worker yang mati tidak membuktikan panggilan backend tidak terjadi, jadi refund bisa melampaui batas.
  Kebocoran paling banyak 1 unit per job yang reservasinya tak terpakai.
* Idempoten per job: job_id yang sudah tercatat hari itu → `reserve` mengembalikan True tanpa menambah `used`
  (redelivery, atau reservasi hand-off eskalasi 13.4 yang dilanjutkan worker cloud).
* `mark_consumed` best-effort: hanya untuk observabilitas (`ai_cloud_quota_reserved_unconsumed`).
* Semua tulis memakai CAS (`create` / `update(last=rev)`). Bucket ber-TTL 2 hari, key lama hilang sendiri.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from datetime import datetime
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from nats.js.errors import KeyNotFoundError, KeyWrongLastSequenceError

from . import metrics

log = logging.getLogger(__name__)

QUOTA_TTL_SECONDS = 2 * 24 * 3600
MAX_CAS_ATTEMPTS = 50


class QuotaKV(Protocol):
    async def get(self, key: str): ...  # -> Entry(value, revision)
    async def create(self, key: str, value: bytes) -> int: ...
    async def update(self, key: str, value: bytes, last: int | None = None) -> int: ...


class QuotaUnavailableError(RuntimeError):
    """KV kuota tidak bisa dibaca/ditulis (NATS putus, CAS terus kalah). Pemanggil menunda job (fail closed)."""


class CloudQuotaStore:
    def __init__(self, kv: QuotaKV, tz: str = "Asia/Jakarta", *,
                 clock: Callable[[], float] = time.time) -> None:
        self._kv = kv
        self._tz = ZoneInfo(tz)
        self._clock = clock

    def day(self) -> str:
        return datetime.fromtimestamp(self._clock(), self._tz).strftime("%Y%m%d")

    def key(self, kind: str) -> str:
        return f"{kind}.{self.day()}"

    async def _read(self, key: str) -> tuple[dict[str, Any], int | None]:
        try:
            entry = await self._kv.get(key)
        except KeyNotFoundError:
            return {"used": 0, "jobs": {}}, None
        if entry is None or not entry.value:
            return {"used": 0, "jobs": {}}, getattr(entry, "revision", None)
        data = json.loads(entry.value)
        data.setdefault("used", 0)
        data.setdefault("jobs", {})
        return data, entry.revision

    async def _write(self, key: str, data: dict[str, Any], rev: int | None) -> None:
        raw = json.dumps(data, separators=(",", ":")).encode()
        if rev is None:
            await self._kv.create(key, raw)
        else:
            await self._kv.update(key, raw, last=rev)

    async def reserve(self, kind: str, job_id: str, per_day: int) -> bool:
        """True = job boleh memanggil cloud (baru dipesan, atau sudah dipesan hari ini). False = kuota habis."""
        key = self.key(kind)
        try:
            for _ in range(MAX_CAS_ATTEMPTS):
                data, rev = await self._read(key)
                if job_id in data["jobs"]:
                    return True
                if data["used"] + 1 > per_day:
                    metrics.CLOUD_QUOTA_USED.labels(kind).set(data["used"])
                    return False
                data["used"] += 1
                data["jobs"][job_id] = "reserved"
                try:
                    await self._write(key, data, rev)
                except KeyWrongLastSequenceError:
                    continue  # instance lain menulis lebih dulu: baca ulang
                self._observe(kind, data)
                log.info("kuota cloud dipesan", extra={"kind": kind, "used": data["used"], "per_day": per_day})
                return True
        except Exception as exc:
            raise QuotaUnavailableError(f"KV kuota cloud tidak tersedia: {exc!r}") from exc
        raise QuotaUnavailableError("CAS kuota cloud terus kalah")

    async def mark_consumed(self, kind: str, job_id: str) -> None:
        """Tandai reservasi job dipakai (worker cloud mulai memanggil backend). Gagal → hanya dicatat."""
        key = self.key(kind)
        try:
            for _ in range(MAX_CAS_ATTEMPTS):
                data, rev = await self._read(key)
                if data["jobs"].get(job_id) != "reserved" or rev is None:
                    return
                data["jobs"][job_id] = "consumed"
                try:
                    await self._write(key, data, rev)
                except KeyWrongLastSequenceError:
                    continue
                self._observe(kind, data)
                return
        except Exception as exc:
            log.warning("gagal menandai kuota cloud consumed", extra={"kind": kind, "error": repr(exc)})

    async def usage(self, kind: str) -> dict[str, Any]:
        """Untuk `GET /v1/routes`: `{day, used, reserved_unconsumed}` hari ini."""
        data, _ = await self._read(self.key(kind))
        pending = sum(1 for v in data["jobs"].values() if v == "reserved")
        return {"day": self.day(), "used": data["used"], "reserved_unconsumed": pending}

    @staticmethod
    def _observe(kind: str, data: dict[str, Any]) -> None:
        metrics.CLOUD_QUOTA_USED.labels(kind).set(data["used"])
        metrics.CLOUD_QUOTA_UNCONSUMED.labels(kind).set(
            sum(1 for v in data["jobs"].values() if v == "reserved"))
