"""Alert ringkas ke Telegram. Non-kritis: kegagalan kirim hanya di-log."""

from __future__ import annotations

import asyncio
import contextlib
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


class GatusReporter:
    """Melaporkan kesehatan pemrosesan job ke *external endpoint* Gatus.

    Gatus yang mengirim alert (Telegram, dll.) — worker hanya push `success=true|false`:
    * segera saat status berubah (≥ ALERT_FAILURE_THRESHOLD kegagalan beruntun / pulih),
    * segera untuk insiden sekali-jadi (publish DLQ gagal, max deliveries),
    * berkala setiap GATUS_PUSH_INTERVAL sebagai heartbeat (Gatus `heartbeat.interval`).
    """

    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None) -> None:
        self._s = settings
        self.enabled = settings.gatus_enabled
        base = (settings.gatus_url or "").rstrip("/")
        self._url = f"{base}/api/v1/endpoints/{settings.gatus_external_key}/external"
        self._client = client or httpx.AsyncClient(timeout=10.0)
        self._pending: set[asyncio.Task[bool]] = set()
        self.consecutive_failures = 0
        self._failing_reason: str | None = None
        self._incident: str | None = None

    def current_state(self) -> tuple[bool, str]:
        if self._incident:
            return False, self._incident
        if self._failing_reason:
            return False, self._failing_reason
        return True, ""

    async def push(self) -> bool:
        if not self.enabled:
            return False
        success, error = self.current_state()
        self._incident = None  # insiden dilaporkan sekali; push berikutnya kembali ke status nyata
        token = self._s.gatus_token.get_secret_value()  # type: ignore[union-attr]
        params = {"success": "true" if success else "false"}
        if error:
            params["error"] = error[:250]
        try:
            resp = await self._client.post(self._url, params=params, headers={"Authorization": f"Bearer {token}"})
        except httpx.HTTPError as exc:
            log.warning("push status ke Gatus gagal", extra={"error": type(exc).__name__})
            return False
        if resp.status_code != 200:
            log.warning("Gatus menolak push status", extra={"status": resp.status_code, "body": resp.text[:200]})
            return False
        return True

    def _push_soon(self) -> None:
        if not self.enabled:
            return
        task = asyncio.create_task(self.push())
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)

    async def run(self, stop_event: asyncio.Event) -> None:
        """Heartbeat berkala sampai stop_event di-set."""
        while not stop_event.is_set():
            await self.push()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), self._s.gatus_push_interval)

    # --- antarmuka alerter (sama dengan TelegramAlerter) --------------------
    def record_failure(self, job_id: str | None, reason: str) -> None:
        self.consecutive_failures += 1
        if self.consecutive_failures >= self._s.alert_failure_threshold:
            was_failing = self._failing_reason is not None
            self._failing_reason = (
                f"{self.consecutive_failures} kegagalan job beruntun (terakhir job={job_id}, alasan={reason})"
            )
            if not was_failing:
                self._push_soon()

    def record_success(self) -> None:
        self.consecutive_failures = 0
        if self._failing_reason is not None:
            self._failing_reason = None
            self._push_soon()

    def record_llm_health(self, healthy: bool) -> None:
        """llama.cpp dipantau Gatus langsung (endpoint /health) — tidak perlu dilaporkan ulang."""

    def notify(self, key: str, text: str, *, bypass_cooldown: bool = False) -> None:
        if key in ("job_failures", "job_recovered", "llm_down", "llm_recovered"):
            return  # sudah tercakup record_* / pemantauan Gatus langsung
        self._incident = text
        self._push_soon()

    async def flush(self, timeout: float = 10.0) -> None:
        if self._pending:
            await asyncio.wait(set(self._pending), timeout=timeout)

    async def aclose(self) -> None:
        await self.flush()
        await self._client.aclose()


class MultiAlerter:
    """Meneruskan setiap kejadian ke semua alerter (Telegram dan/atau Gatus)."""

    def __init__(self, alerters: list) -> None:
        self.alerters = alerters

    def record_failure(self, job_id: str | None, reason: str) -> None:
        for a in self.alerters:
            a.record_failure(job_id, reason)

    def record_success(self) -> None:
        for a in self.alerters:
            a.record_success()

    def record_llm_health(self, healthy: bool) -> None:
        for a in self.alerters:
            a.record_llm_health(healthy)

    def notify(self, key: str, text: str, *, bypass_cooldown: bool = False) -> None:
        for a in self.alerters:
            a.notify(key, text, bypass_cooldown=bypass_cooldown)

    async def flush(self, timeout: float = 10.0) -> None:
        for a in self.alerters:
            await a.flush(timeout)

    async def aclose(self) -> None:
        for a in self.alerters:
            await a.aclose()


def build_alerter(settings: Settings) -> MultiAlerter:
    alerters: list = []
    if settings.gatus_enabled:
        alerters.append(GatusReporter(settings))
    if settings.telegram_enabled or not alerters:
        alerters.append(TelegramAlerter(settings))  # nonaktif = hanya log
    return MultiAlerter(alerters)
