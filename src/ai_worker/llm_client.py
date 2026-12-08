"""Klien llama.cpp (OpenAI-compatible `/v1/chat/completions`)."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

import httpx

from .config import Settings
from .errors import PermanentJobError, TransientLLMError
from .log import log_context
from .models import JobRequest
from .retry import retry_async

log = logging.getLogger(__name__)

RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})


@dataclass(slots=True)
class LLMResponse:
    content: str
    model: str | None
    finish_reason: str | None
    usage: dict[str, Any] | None
    attempts: int
    raw: dict[str, Any] = field(repr=False, default_factory=dict)


def _retry_after(resp: httpx.Response) -> float | None:
    value = resp.headers.get("retry-after")
    try:
        return float(value) if value is not None else None
    except ValueError:
        return None


class LlamaClient:
    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None) -> None:
        self._s = settings
        headers = {"Content-Type": "application/json"}
        if settings.llm_api_key:
            headers["Authorization"] = f"Bearer {settings.llm_api_key.get_secret_value()}"
        self._client = client or httpx.AsyncClient(
            base_url=settings.llm_base_url,
            headers=headers,
            timeout=httpx.Timeout(
                connect=settings.llm_connect_timeout,
                read=settings.llm_read_timeout,
                write=settings.llm_connect_timeout,
                pool=settings.llm_connect_timeout,
            ),
            limits=httpx.Limits(max_connections=settings.llm_max_concurrency + 2),
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    def build_payload(self, job: JobRequest) -> dict[str, Any]:
        params = job.params.model_dump(exclude_none=True)
        params.setdefault("max_tokens", self._s.llm_default_max_tokens)
        return {
            "model": job.model or self._s.llm_model,
            "messages": job.chat_messages(),
            "stream": False,
            **params,
        }

    async def _call_once(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            resp = await self._client.post("/v1/chat/completions", json=payload)
        except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
            raise TransientLLMError(f"llama.cpp tidak bisa dihubungi: {exc!r}", unavailable=True) from exc
        except httpx.TimeoutException as exc:
            raise TransientLLMError(f"timeout ke llama.cpp: {type(exc).__name__}") from exc
        except httpx.TransportError as exc:
            raise TransientLLMError(f"koneksi ke llama.cpp gagal: {exc!r}") from exc

        if resp.status_code in RETRYABLE_STATUS:
            raise TransientLLMError(
                f"llama.cpp HTTP {resp.status_code}: {resp.text[:200]}", retry_after=_retry_after(resp),
                unavailable=resp.status_code == 503,  # llama-server: model sedang dimuat
            )
        if resp.status_code >= 400:
            raise PermanentJobError(f"llama.cpp HTTP {resp.status_code}: {resp.text[:500]}")
        try:
            body = resp.json()
            choice = body["choices"][0]
            message = choice["message"]
            content = message.get("content")
            if content is None:  # model reasoning bisa mengembalikan content=null
                content = message["content"] = ""
            if not isinstance(content, str):
                raise TypeError("content bukan string")
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise TransientLLMError(f"respons llama.cpp tidak valid: {exc!r}") from exc

        if not content.strip():
            if choice.get("finish_reason") == "length":
                # Budget token habis (biasanya untuk reasoning) sebelum jawaban ditulis:
                # mengulang dengan max_tokens yang sama akan gagal lagi → gagal permanen.
                raise PermanentJobError(
                    f"max_tokens ({payload.get('max_tokens')}) habis sebelum model menulis jawaban "
                    f"(completion_tokens={(body.get('usage') or {}).get('completion_tokens')}, kemungkinan "
                    "terpakai untuk reasoning); naikkan params.max_tokens"
                )
            raise TransientLLMError(f"model mengembalikan jawaban kosong (finish_reason={choice.get('finish_reason')})")
        return body

    async def chat(self, job: JobRequest) -> LLMResponse:
        payload = self.build_payload(job)
        last_attempt = 0

        async def attempt(n: int) -> dict[str, Any]:
            nonlocal last_attempt
            last_attempt = n
            with log_context(llm_attempt=n):
                return await self._call_once(payload)

        def on_retry(n: int, exc: BaseException, delay: float) -> None:
            log.warning(
                "llm request gagal, retry",
                extra={"llm_attempt": n, "retry_in_s": round(delay, 2), "error": str(exc)},
            )

        body = await retry_async(
            attempt,
            max_retries=self._s.llm_max_retries,
            base=self._s.llm_backoff_base,
            max_delay=self._s.llm_backoff_max,
            on_retry=on_retry,
        )
        choice = body["choices"][0]
        return LLMResponse(
            content=choice["message"]["content"],
            model=body.get("model"),
            finish_reason=choice.get("finish_reason"),
            usage=body.get("usage"),
            attempts=last_attempt,
            raw=body,
        )

    async def discover_slots(self) -> int | None:
        """Jumlah slot paralel llama.cpp dari `GET /slots` (list per slot). None = tidak diketahui.

        404/501 (endpoint dimatikan, `--no-slots`) atau format lain (mis. router mode) bukan error.
        """
        try:
            resp = await self._client.get("/slots", timeout=self._s.llm_connect_timeout)
        except httpx.HTTPError:
            return None
        if resp.status_code != 200:
            return None
        try:
            data = resp.json()
        except ValueError:
            return None
        return len(data) if isinstance(data, list) and data else None

    async def health_check(self) -> bool:
        """llama.cpp `/health` → 200 jika model siap (503 saat loading)."""
        try:
            resp = await self._client.get("/health", timeout=self._s.llm_connect_timeout)
            return resp.status_code == 200
        except httpx.HTTPError:
            return False
