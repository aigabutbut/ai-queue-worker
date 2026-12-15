"""Lease di JetStream KV dengan CAS: klaim, renew, ambil alih yang kedaluwarsa, release (Langkah 8a, ADR 0001).

Pola yang ditiru (sudah teruji, bukan rancangan baru):
* Kubernetes `coordination.k8s.io/Lease` + client-go leaderelection: catatan pemegang berisi batas waktu
  (`renewTime + leaseDurationSeconds`), setiap tulis memakai `resourceVersion` (= revisi KV, `last=rev`), dan
  kandidat yang melihat lease masih hidup menunggu satu periode lalu hanya mengambil alih bila catatannya tidak
  berubah selama itu;
* etcd/Consul lock: hanya pemegang revisi terakhir yang boleh renew atau release (release = delete `last=rev`),
  sehingga instance yang sudah diambil alih tidak pernah menimpa atau menghapus milik pemegang baru.

Helper ini tidak tahu isi nilai: pemanggil memberi `make_value(lease_until)` dan `read_expiry(raw)`. Nilai yang
tidak terbaca (`read_expiry` → None) dianggap kedaluwarsa. Jam dinding dipakai seperti aslinya: jam host yang
meleset bisa memperpendek/memperpanjang lease, jadi pemakai yang butuh kebenaran mutlak tetap memagari tulisnya
sendiri dengan CAS (contoh: pagar status job di `ai_worker.processor`).

Dipakai registry instance (`ai_worker.registry`) dan nanti Supervisor/Scheduler/ALC. Pagar status job dan slot
GPU (`ai_worker.slots`) sengaja TIDAK memakai helper ini: semantiknya lebih khusus (status job, petunjuk antre slot,
`{}` sebagai slot kosong), lihat ADR 0001.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Literal, Protocol

from nats.js.errors import BadRequestError, KeyNotFoundError, KeyWrongLastSequenceError

# nats-py menerjemahkan revisi basi ke KeyWrongLastSequenceError hanya di create/update; `delete(last=)` basi
# (termasuk key sudah hilang) sampai sebagai BadRequestError err_code 10071 (terbukti e2e nats-server 2.12.7).
WRONG_LAST_SEQUENCE = 10071
# Tulisan renew yang hasilnya tidak pasti (timeout) yang diingat untuk dikenali kembali; tiap nilai unik karena
# memuat batas waktu lease, jadi cocok persis = pasti tulisan kita.
MAX_UNCONFIRMED = 8


class LeaseKV(Protocol):
    async def get(self, key: str): ...  # -> Entry(value, revision)
    async def create(self, key: str, value: bytes) -> int: ...
    async def update(self, key: str, value: bytes, last: int | None = None) -> int: ...
    async def delete(self, key: str, last: int | None = None) -> bool: ...


class LeaseConflict(Exception):
    """Lease dipegang pihak lain. `reason`: `live` (pemegang masih hidup) | `changed` (berubah saat ambil alih)."""

    def __init__(self, key: str, reason: Literal["live", "changed"]) -> None:
        super().__init__(f"lease {key!r}: {reason}")
        self.key = key
        self.reason = reason


class KvLease:
    def __init__(self, kv: LeaseKV, key: str, *, ttl: float, make_value: Callable[[float], bytes],
                 read_expiry: Callable[[bytes], float | None], clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
        self._kv = kv
        self.key = key
        self._ttl = ttl
        self._make_value = make_value
        self._read_expiry = read_expiry
        self._clock = clock
        self._sleep = sleep
        self.revision: int | None = None
        self.lost = False  # True = diambil alih pihak lain; tidak pernah menulis lagi
        self._unconfirmed: list[bytes] = []  # nilai renew yang gagal dikonfirmasi (lihat renew)

    def _value(self) -> bytes:
        return self._make_value(self._clock() + self._ttl)

    def _live(self, raw: bytes | None) -> bool:
        if not raw:
            return False
        until = self._read_expiry(raw)
        return until is not None and until > self._clock()

    async def acquire(self, *, settle: float | None = None) -> Literal["created", "taken_over"]:
        """Klaim lease. Lease hidup: tanpa `settle` → LeaseConflict("live"); dengan `settle` tunggu sekali lalu
        ambil alih hanya bila revisinya tidak berubah (pemegangnya crash). Gagal CAS → LeaseConflict("changed")."""
        try:
            self.revision = await self._kv.create(self.key, self._value())
            self.lost = False
            return "created"
        except KeyWrongLastSequenceError:
            pass  # key sudah ada
        entry = await self._kv.get(self.key)
        if self._live(entry.value):
            if settle is None:
                raise LeaseConflict(self.key, "live")
            await self._sleep(settle)
            again = await self._kv.get(self.key)
            if again.revision != entry.revision:
                raise LeaseConflict(self.key, "live")
            entry = again
        try:
            self.revision = await self._kv.update(self.key, self._value(), last=entry.revision)
        except KeyWrongLastSequenceError as exc:
            raise LeaseConflict(self.key, "changed") from exc
        self.lost = False
        return "taken_over"

    async def renew(self) -> bool:
        """Perpanjang lease. False bila belum diklaim, sudah dilepas, atau diambil alih (`lost` jadi True).

        Update yang gagal di sisi klien (timeout/putus) bisa saja sudah ditulis server: revisi lokal lalu basi dan
        update berikutnya ditolak. Sebelum menyatakan `lost`, catatan dibaca ulang; bila isinya persis salah satu
        tulisan kita yang hasilnya belum pasti, revisinya diadopsi dan renew diulang sekali (kejadian 2026-12-15:
        worker cloud berhenti heartbeat setelah satu TimeoutError)."""
        if self.lost or self.revision is None:
            return False
        for attempt in range(2):
            value = self._value()
            try:
                self.revision = await self._kv.update(self.key, value, last=self.revision)
                self._unconfirmed.clear()
                return True
            except KeyWrongLastSequenceError:
                if attempt or not await self._adopt_own_write():
                    break
            except BaseException:
                self._unconfirmed = [*self._unconfirmed, value][-MAX_UNCONFIRMED:]
                raise
        self.lost = True
        return False

    async def _adopt_own_write(self) -> bool:
        """True bila catatan sekarang = tulisan kita yang tadi gagal dikonfirmasi (revisi diambil darinya)."""
        if not self._unconfirmed:
            return False
        try:
            entry = await self._kv.get(self.key)
        except KeyNotFoundError:
            return False
        if entry.value not in self._unconfirmed:
            return False
        self.revision = entry.revision
        self._unconfirmed.clear()
        return True

    async def release(self) -> None:
        """Hapus catatan milik sendiri saja (`last=rev`). Sudah diambil alih / sudah hilang = diam. Error lain
        (NATS putus) diteruskan; lease tetap dianggap dilepas dan kedaluwarsa sendiri."""
        if self.lost or self.revision is None:
            return
        try:
            await self._kv.delete(self.key, last=self.revision)
        except (KeyWrongLastSequenceError, KeyNotFoundError):
            pass
        except BadRequestError as exc:
            if exc.err_code != WRONG_LAST_SEQUENCE:
                raise
        finally:
            self.revision = None
