"""Slot pool terdistribusi: kapasitas inference satu backend LLM dibagi lintas instance worker.

KV `AI_LLM_SLOTS`:
* `<backend_id>.cap`  → `{"capacity": n, "by": worker_id}`; disepakati semua instance.
* `<backend_id>.<n>`  → `{holder, nonce, job_id, lease_until, acquired_at}`; `{}` / tidak ada = kosong.
* `<backend_id>.want` → `{by, nonce, until}`: petunjuk "ada instance yang menunggu slot" (handoff fairness).

Semua tulis slot memakai CAS (`create` / `update(last=rev)`), tidak pernah `put` / `delete`, sehingga instance yang
sudah kehilangan slot tidak bisa membebaskan slot milik instance lain.

Handoff fairness (`.want`): instance yang mendapati pool penuh menulis petunjuk menunggu (CAS; tidak menimpa
petunjuk segar instance lain). Selama petunjuk segar milik instance LAIN ada, `acquire` tidak mencoba slot dan
mengalah satu putaran. Tanpa ini instance yang baru selesai selalu mengambil lagi slotnya dalam <0,1 dtk,
sementara instance lain yang polling tiap SLOT_POLL_INTERVAL kelaparan. Petunjuk kedaluwarsa sendiri
(`want_ttl`) bila penunggunya mati, dan dikosongkan penunggunya begitu ia mendapat slot.

Sifatnya **AP / best-effort**: saat partisi atau jam host meleset, concurrent backend bisa sementara melebihi
kapasitas (paling banyak +1 per slot yang hilang, selama SLOT_LEASE_SECONDS). Kebenaran hasil job tetap dijaga
pagar CAS job (`processor.py`). Ini bukan pengganti `--parallel` llama.cpp.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import secrets
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Protocol

from nats.js.errors import KeyNotFoundError, KeyWrongLastSequenceError

from . import metrics
from .config import Settings
from .models import utcnow

log = logging.getLogger(__name__)

RELEASE_TIMEOUT = 5.0
EMPTY = b"{}"


class SlotKV(Protocol):
    async def get(self, key: str): ...  # -> Entry(value, revision)
    async def create(self, key: str, value: bytes) -> int: ...
    async def update(self, key: str, value: bytes, last: int | None = None) -> int: ...


@dataclass
class Slot:
    key: str
    revision: int
    acquired_at: str
    job_id: str | None = None
    lost: bool = False  # diambil alih instance lain: jangan tulis apa pun lagi
    released: bool = False
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class SlotPool:
    def __init__(self, kv: SlotKV, settings: Settings, *, clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 rng: random.Random | None = None) -> None:
        assert settings.backend_id, "SlotPool butuh BACKEND_ID"
        self._kv = kv
        self._s = settings
        self._clock = clock
        self._sleep = sleep
        self._rng = rng or random.Random()
        self.backend_id = settings.backend_id
        self.nonce = secrets.token_hex(8)
        self.capacity = 1
        self.held = 0

    @property
    def cap_key(self) -> str:
        return f"{self.backend_id}.cap"

    @property
    def want_key(self) -> str:
        return f"{self.backend_id}.want"

    @property
    def want_ttl(self) -> float:
        """Dua putaran polling terlama (interval × 1,5 jitter) + latensi: penunggu hidup selalu sempat memperbarui."""
        return self._s.slot_poll_interval * 3 + 1

    # ------------------------------------------------------------- kapasitas
    async def init_capacity(self, discovered: int | None) -> int:
        """Sepakati kapasitas backend di key `.cap`. Config (LLM_BACKEND_SLOTS) menang atas discovery."""
        configured = self._s.llm_backend_slots
        if configured is not None and discovered is not None and configured != discovered:
            log.warning("LLM_BACKEND_SLOTS berbeda dengan GET /slots backend; nilai config dipakai",
                        extra={"configured": configured, "discovered": discovered})
        wanted = configured or discovered or 1
        try:
            await self._kv.create(self.cap_key, self._cap_value(wanted))
            self._set_capacity(wanted)
            log.info("kapasitas backend dicatat", extra={"backend_id": self.backend_id, "capacity": wanted})
            return wanted
        except KeyWrongLastSequenceError:
            pass
        entry = await self._kv.get(self.cap_key)
        stored = self._parse_cap(entry.value)
        if configured is not None and stored != configured:
            # Admin mengubah LLM_BACKEND_SLOTS: instance ini memperbarui nilai bersama (instance lain ikut
            # membaca ulang saat acquire). Konflik CAS = instance lain baru saja menulis; pakai nilainya.
            try:
                await self._kv.update(self.cap_key, self._cap_value(configured), last=entry.revision)
                log.warning("kapasitas backend diubah oleh config instance ini",
                            extra={"backend_id": self.backend_id, "old": stored, "new": configured})
                stored = configured
            except KeyWrongLastSequenceError:
                stored = self._parse_cap((await self._kv.get(self.cap_key)).value) or wanted
        self._set_capacity(stored or wanted)
        return self.capacity

    async def refresh_capacity(self) -> int:
        try:
            entry = await self._kv.get(self.cap_key)
        except KeyNotFoundError:
            return self.capacity
        cap = self._parse_cap(entry.value)
        if cap and cap != self.capacity:
            log.info("kapasitas backend berubah", extra={"old": self.capacity, "new": cap})
            self._set_capacity(cap)
        return self.capacity

    def _cap_value(self, n: int) -> bytes:
        return json.dumps({"capacity": n, "by": self._s.worker_id}).encode()

    @staticmethod
    def _parse_cap(raw: bytes | None) -> int | None:
        try:
            cap = int(json.loads(raw or b"{}")["capacity"])
        except (ValueError, KeyError, TypeError):
            return None
        return cap if cap >= 1 else None

    def _set_capacity(self, n: int) -> None:
        self.capacity = n
        metrics.BACKEND_SLOTS.labels(self.backend_id).set(n)

    # ---------------------------------------------------------------- acquire
    async def acquire(self, stop: asyncio.Event | None = None, timeout: float | None = None,
                      has_work: Callable[[], Awaitable[bool]] | None = None) -> Slot | None:
        """Ambil satu slot kosong / kedaluwarsa; tunggu kalau semua penuh. None = `stop` di-set atau timeout.

        `has_work`: apakah antrean instance ini punya pesan menunggu. Hanya instance yang punya pekerjaan
        menulis petunjuk `.want`, agar instance yang antreannya kosong tidak merebut giliran instance sibuk.
        """
        started = time.monotonic()
        while True:
            await self.refresh_capacity()
            if not await self.others_waiting():  # instance lain lebih dulu menunggu: mengalah satu putaran
                order = list(range(self.capacity))
                self._rng.shuffle(order)
                for n in order:
                    slot = await self._try(f"{self.backend_id}.{n}")
                    if slot is not None:
                        metrics.SLOT_WAIT.observe(time.monotonic() - started)
                        self.held += 1
                        metrics.SLOTS_HELD.set(self.held)
                        await self._clear_want()
                        return slot
            if timeout != 0 and (has_work is None or await has_work()):
                await self._announce_want()
            if stop is not None and stop.is_set():
                return None
            if timeout is not None and time.monotonic() - started >= timeout:
                return None
            delay = self._s.slot_poll_interval * (1 + self._rng.uniform(0, 0.5))
            if stop is None:
                await self._sleep(delay)
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), delay)

    async def _try(self, key: str) -> Slot | None:
        acquired_at = utcnow().isoformat()
        value = self._record(None, acquired_at)
        try:
            entry = await self._kv.get(key)
        except KeyNotFoundError:
            entry = None
        try:
            if entry is None:
                rev = await self._kv.create(key, value)
            elif self._is_free(entry.value):
                rev = await self._kv.update(key, value, last=entry.revision)
            else:
                return None
        except KeyWrongLastSequenceError:
            return None  # instance lain menang lebih dulu
        if entry is not None and entry.value not in (b"", EMPTY):
            log.warning("slot kedaluwarsa diambil alih (pemegang lama mati / terputus?)",
                        extra={"slot": key, "old": entry.value[:200].decode(errors="replace")})
        return Slot(key, rev, acquired_at)

    # ------------------------------------------------------ handoff fairness
    async def _announce_want(self) -> bool:
        """Tulis/perbarui petunjuk menunggu. False = instance lain sudah lebih dulu menunggu (antre di belakangnya)."""
        value = json.dumps({"by": self._s.worker_id, "nonce": self.nonce,
                            "until": self._clock() + self.want_ttl}).encode()
        try:
            try:
                entry = await self._kv.get(self.want_key)
            except KeyNotFoundError:
                await self._kv.create(self.want_key, value)
                return True
            if self._fresh_other(entry.value):
                return False
            await self._kv.update(self.want_key, value, last=entry.revision)
            return True
        except Exception as exc:  # hanya petunjuk: gagal (termasuk kalah CAS) = coba lagi putaran berikut
            log.debug("gagal menulis petunjuk menunggu slot", extra={"error": repr(exc)})
            return False

    def _fresh_other(self, raw: bytes | None) -> bool:
        try:
            want = json.loads(raw or b"{}")
            return want.get("nonce") not in (None, self.nonce) and float(want.get("until", 0)) > self._clock()
        except (ValueError, TypeError, AttributeError):
            return False

    async def _clear_want(self) -> None:
        with contextlib.suppress(Exception):
            entry = await self._kv.get(self.want_key)
            if json.loads(entry.value or b"{}").get("nonce") == self.nonce:
                await self._kv.update(self.want_key, EMPTY, last=entry.revision)

    async def others_waiting(self) -> bool:
        """True kalau instance lain baru-baru ini gagal mendapat slot backend ini dan masih menunggu."""
        try:
            return self._fresh_other((await self._kv.get(self.want_key)).value)
        except Exception:
            return False

    def _is_free(self, raw: bytes | None) -> bool:
        try:
            lease_until = float(json.loads(raw or b"{}").get("lease_until", 0))
        except (ValueError, TypeError, AttributeError):
            return True  # format asing: anggap basi
        return lease_until < self._clock()

    def _record(self, job_id: str | None, acquired_at: str) -> bytes:
        return json.dumps({
            "holder": self._s.worker_id, "nonce": self.nonce, "job_id": job_id,
            "lease_until": self._clock() + self._s.slot_lease, "acquired_at": acquired_at,
        }).encode()

    # ------------------------------------------------------ renew & release
    async def renew(self, slot: Slot) -> None:
        """Dipanggil heartbeat. CAS gagal = slot diambil alih: tandai hilang, request berjalan dibiarkan."""
        async with slot.lock:
            if slot.lost or slot.released:
                return
            try:
                slot.revision = await self._kv.update(slot.key, self._record(slot.job_id, slot.acquired_at),
                                                      last=slot.revision)
            except KeyWrongLastSequenceError:
                self._mark_lost(slot)
            except Exception as exc:  # NATS putus sesaat: dicoba lagi di detak berikut
                log.warning("gagal memperpanjang lease slot", extra={"slot": slot.key, "error": repr(exc)})

    async def release(self, slot: Slot) -> None:
        """Kosongkan slot (CAS ke `{}`). Aman dipanggil berkali-kali dan saat task sedang dibatalkan."""
        async with slot.lock:
            if slot.released:
                return
            slot.released = True
            self.held = max(0, self.held - 1)
            metrics.SLOTS_HELD.set(self.held)
            if slot.lost:
                return
            try:
                await asyncio.wait_for(asyncio.shield(self._kv.update(slot.key, EMPTY, last=slot.revision)),
                                       RELEASE_TIMEOUT)
            except KeyWrongLastSequenceError:
                self._mark_lost(slot)
            except (Exception, asyncio.CancelledError) as exc:
                log.warning("gagal melepas slot; kedaluwarsa sendiri setelah lease",
                            extra={"slot": slot.key, "error": repr(exc)})
                if isinstance(exc, asyncio.CancelledError):
                    raise

    def _mark_lost(self, slot: Slot) -> None:
        slot.lost = True
        metrics.SLOT_LOST.inc()
        log.error("slot backend diambil alih instance lain; request berjalan dilanjutkan (kapasitas bisa "
                  "terlampaui sementara)", extra={"slot": slot.key, "job_id": slot.job_id})
