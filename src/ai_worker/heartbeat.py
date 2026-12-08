"""Kirim `in_progress()` berkala agar JetStream tidak redeliver pesan yang masih diproses.

Opsional `on_beat` dipanggil sesudahnya pada setiap detak (worker memakainya untuk memperpanjang lease KV job),
lalu setiap callback di `extra_beats` (mis. memperpanjang lease slot backend).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable
from typing import Protocol

log = logging.getLogger(__name__)


class SupportsInProgress(Protocol):
    async def in_progress(self) -> None: ...


class Heartbeat:
    def __init__(self, msg: SupportsInProgress, interval: float,
                 on_beat: Callable[[], Awaitable[None]] | None = None,
                 extra_beats: list[Callable[[], Awaitable[None]]] | None = None) -> None:
        self._msg = msg
        self._beats = [b for b in (on_beat, *(extra_beats or [])) if b is not None]
        self._interval = interval
        self._task: asyncio.Task[None] | None = None

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self._interval)
            try:
                await self._msg.in_progress()
            except Exception as exc:  # koneksi putus sesaat — coba lagi di interval berikut
                log.warning("heartbeat in_progress gagal", extra={"error": repr(exc)})
            for beat in self._beats:
                try:
                    await beat()
                except Exception as exc:  # pemanggil menangani errornya sendiri; ini jaring pengaman
                    log.warning("heartbeat on_beat gagal", extra={"error": repr(exc)})

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="heartbeat")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def __aenter__(self) -> Heartbeat:
        self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()
