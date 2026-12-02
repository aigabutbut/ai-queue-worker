"""Alert ringkas ke Telegram. Non-kritis: kegagalan kirim hanya di-log."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable

import httpx

from .config import Settings

log = logging.getLogger(__name__)


class TelegramAlerter:
    def __init__(
        self,
        settings: Settings,
        client: httpx.AsyncClient | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._s = settings
        self.enabled = settings.telegram_enabled
        self._client = client or httpx.AsyncClient(timeout=10.0)
        self._clock = clock
        self._last_sent: dict[str, float] = {}
        self._pending: set[asyncio.Task[bool]] = set()

        self.consecutive_failures = 0
        self._failing = False
        self._health_failures = 0
        self._llm_down = False

    # --- pengiriman --------------------------------------------------------
    def _cooldown_ok(self, key: str) -> bool:
        last = self._last_sent.get(key)
        return last is None or self._clock() - last >= self._s.alert_cooldown_seconds

    async def send(self, key: str, text: str, *, bypass_cooldown: bool = False) -> bool:
        if not self.enabled:
            log.info("alert (telegram nonaktif)", extra={"alert": key, "text": text})
            return False
        if not bypass_cooldown and not self._cooldown_ok(key):
            return False
        self._last_sent[key] = self._clock()
        token = self._s.telegram_bot_token.get_secret_value()  # type: ignore[union-attr]
        url = f"{self._s.telegram_api_base}/bot{token}/sendMessage"
        body = {
            "chat_id": self._s.telegram_chat_id,
            "text": f"[ai-worker {self._s.worker_id}] {text}"[:4000],
            "disable_web_page_preview": True,
        }
        try:
            resp = await self._client.post(url, json=body)
            if resp.status_code != 200:
                log.warning("telegram menolak alert", extra={"alert": key, "status": resp.status_code})
                return False
            return True
        except httpx.HTTPError as exc:
            # Jangan log URL (berisi token).
            log.warning("gagal kirim alert telegram", extra={"alert": key, "error": type(exc).__name__})
            return False

    def notify(self, key: str, text: str, *, bypass_cooldown: bool = False) -> None:
        """Fire-and-forget agar alert tidak menahan ack pesan."""
        task = asyncio.create_task(self.send(key, text, bypass_cooldown=bypass_cooldown))
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)

    async def flush(self, timeout: float = 10.0) -> None:
        if self._pending:
            await asyncio.wait(set(self._pending), timeout=timeout)

    async def aclose(self) -> None:
        await self.flush()
        await self._client.aclose()

    # --- aturan alert ------------------------------------------------------
    def record_failure(self, job_id: str | None, reason: str) -> None:
        self.consecutive_failures += 1
        if self.consecutive_failures >= self._s.alert_failure_threshold:
            self._failing = True
            self.notify(
                "job_failures",
                f"⚠️ {self.consecutive_failures} kegagalan job beruntun. Terakhir: job={job_id} "
                f"alasan={reason}",
            )

    def record_success(self) -> None:
        if self._failing:
            self.notify("job_recovered", "✅ Pemrosesan job pulih.", bypass_cooldown=True)
        self._failing = False
        self.consecutive_failures = 0

    def record_llm_health(self, healthy: bool) -> None:
        if healthy:
            if self._llm_down:
                self.notify("llm_recovered", "✅ llama.cpp kembali merespons.", bypass_cooldown=True)
            self._llm_down = False
            self._health_failures = 0
            return
        self._health_failures += 1
        if self._health_failures >= self._s.llm_health_fail_threshold:
            self._llm_down = True
            self.notify(
                "llm_down",
                f"🔴 llama.cpp tidak merespons ({self._health_failures}x health check gagal) "
                f"di {self._s.llm_base_url}",
            )
