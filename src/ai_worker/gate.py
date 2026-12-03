"""Gerbang ketersediaan llama.cpp (circuit breaker sederhana).

Saat llama.cpp tidak tersedia (koneksi ditolak / HTTP 503 saat model dimuat), worker:
* berhenti mengambil pesan baru (pesan tetap aman di stream),
* menahan job yang sudah dipegang sampai gerbang terbuka atau LLM_QUEUE_TIMEOUT,
* tidak menghitung kegagalan itu sebagai percobaan pemrosesan.
Gerbang dibuka kembali oleh health check (`/health` → 200).
"""

from __future__ import annotations

import asyncio
import logging
import time

from . import metrics

log = logging.getLogger(__name__)


class LLMGate:
    def __init__(self) -> None:
        self._up = asyncio.Event()
        self._up.set()
        self.down_since: float | None = None

    @property
    def available(self) -> bool:
        return self._up.is_set()

    def mark_down(self, reason: str) -> None:
        if self._up.is_set():
            self._up.clear()
            self.down_since = time.monotonic()
            metrics.LLM_UP.set(0)
            log.warning("llama.cpp tidak tersedia, pengambilan job dijeda", extra={"reason": reason[:200]})

    def mark_up(self) -> None:
        metrics.LLM_UP.set(1)
        if not self._up.is_set():
            down_for = time.monotonic() - (self.down_since or time.monotonic())
            self._up.set()
            self.down_since = None
            log.info("llama.cpp tersedia lagi, pengambilan job dilanjutkan", extra={"down_s": round(down_for, 1)})

    async def wait_available(self, timeout: float) -> bool:
        if self._up.is_set():
            return True
        try:
            async with asyncio.timeout(timeout):
                await self._up.wait()
            return True
        except TimeoutError:
            return False
