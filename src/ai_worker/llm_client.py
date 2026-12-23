"""Klien llama.cpp (OpenAI-compatible `/v1/chat/completions` dan `/v1/embeddings`)."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import httpx

from . import metrics
from .config import Settings
from .errors import EmptyReplyError, LengthExhaustedError, PermanentJobError, TransientLLMError, WorkerError
from .log import log_context
from .models import JobRequest
from .retry import retry_async

log = logging.getLogger(__name__)

RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})


@dataclass(slots=True)
class Progress:
    """Jawaban yang sudah tertulis; diisi selama stream sehingga tetap ada saat permintaan gagal atau dibatalkan."""

    kept: str = ""  # dari permintaan sebelumnya
    new: str = ""  # dari permintaan yang sedang berjalan
    fresh: bool = False  # permintaan berjalan menulis dari awal: `new` berdiri sendiri

    @property
    def text(self) -> str:
        if self.fresh or _same_start(self.kept, self.new):
            return max(self.kept, self.new, key=len)  # tulisan ulang yang belum sejauh yang lama belum berguna
        return _join(self.kept, self.new) if self.new.strip() else self.kept

    def finish(self, content: str) -> None:
        """Permintaan selesai: gabungkan `content`, atau pakai apa adanya bila model menulis ulang dari awal."""
        restarted = self.fresh or (len(content.strip()) >= 12 and _same_start(self.kept, content))
        self.kept = content if restarted else _join(self.kept, content)
        self.new, self.fresh = "", False


def _same_start(old: str, new: str) -> bool:
    old, new = old.strip()[:40], new.strip()[:40]
    return len(old) >= 12 and bool(new) and old.startswith(new)


def _join(old: str, new: str) -> str:
    old = _whole_lines(old)
    if old.count("```") % 2:  # blok kode masih terbuka: buang ```json yang dibuka model sekali lagi
        new = re.sub(r"^\s*```\w+\n", "", new)
    return old + new


def _whole_lines(text: str) -> str:
    """Buang baris terakhir yang belum selesai: disambung di tengahnya, model sering melewatkan sisa barisnya."""
    cut = text.rfind("\n") + 1
    return text[:cut] if cut and len(text) - cut <= 400 else text


@dataclass(slots=True)
class LLMResponse:
    content: str
    model: str | None
    finish_reason: str | None
    usage: dict[str, Any] | None
    attempts: int
    raw: dict[str, Any] = field(repr=False, default_factory=dict)


@dataclass(slots=True)
class EmbeddingResponse:
    vectors: list[list[float]]
    model: str | None
    usage: dict[str, Any] | None
    attempts: int

    @property
    def dim(self) -> int:
        return len(self.vectors[0]) if self.vectors else 0


# Potongan terakhir disertakan: tanpa itu Qwen4 menulis ulang dari awal.
CONTINUE_PROMPT = ("Jawabanmu terputus. Teks terakhir yang sudah diterima:\n<<<{tail}>>>\nTulis HANYA teks yang datang "
                   "sesudahnya, mulai dari karakter berikutnya, sampai selesai. Jangan mengulang bagian yang "
                   "sudah ada, jangan membuka blok kode baru, tanpa pembuka atau komentar.")


def _sum_usage(a: dict[str, Any] | None, b: dict[str, Any] | None) -> dict[str, Any] | None:
    """Jumlahkan hitungan token (angka) dari beberapa permintaan; field lain diambil dari permintaan pertama."""
    if not a or not b:
        return a or b
    out = dict(a)
    for k, v in b.items():
        if isinstance(v, int) and isinstance(a.get(k, 0), int):
            out[k] = a.get(k, 0) + v
        else:
            out.setdefault(k, v)
    return out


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
        payload: dict[str, Any] = {
            "model": job.model or self._s.llm_model,
            "messages": job.chat_messages(),
            "stream": self._s.llm_stream,
            **params,
        }
        if self._s.llm_stream:
            payload["stream_options"] = {"include_usage": True}
        return payload

    @staticmethod
    @asynccontextmanager
    async def _transport_errors() -> AsyncIterator[None]:
        """Pemetaan error transport httpx → TransientLLMError (dipakai juga saat membaca stream)."""
        try:
            yield
        except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
            raise TransientLLMError(f"llama.cpp tidak bisa dihubungi: {exc!r}", unavailable=True) from exc
        except httpx.TimeoutException as exc:
            raise TransientLLMError(f"timeout ke llama.cpp: {type(exc).__name__}") from exc
        except httpx.TransportError as exc:
            raise TransientLLMError(f"koneksi ke llama.cpp gagal: {exc!r}") from exc

    async def _post(self, path: str, payload: dict[str, Any]) -> httpx.Response:
        """POST + pemetaan error transport/HTTP yang sama untuk chat dan embedding."""
        async with self._transport_errors():
            resp = await self._client.post(path, json=payload)
        self._raise_for_status(resp)
        return resp

    def _raise_for_status(self, resp: httpx.Response) -> None:
        if resp.status_code in RETRYABLE_STATUS:
            raise TransientLLMError(
                f"llama.cpp HTTP {resp.status_code}: {resp.text[:200]}", retry_after=_retry_after(resp),
                # llama-server: 503 = model sedang dimuat. Proxy cloud: 503 = upstream gagal (LLM_503_IS_LOADING=false).
                unavailable=resp.status_code == 503 and self._s.llm_503_is_loading,
            )
        if resp.status_code >= 400:
            raise PermanentJobError(f"llama.cpp HTTP {resp.status_code}: {resp.text[:500]}", status=resp.status_code)

    async def _post_stream(self, payload: dict[str, Any], progress: Progress) -> dict[str, Any]:
        """POST stream (SSE) lalu gabungkan chunk menjadi body bentuk non-stream (`choices[0].message`)."""
        async with self._transport_errors(), self._client.stream("POST", "/v1/chat/completions", json=payload) as resp:
            if resp.status_code >= 400:
                await resp.aread()
                self._raise_for_status(resp)
            return await self._collect_sse(resp, progress)

    @staticmethod
    async def _collect_sse(resp: httpx.Response, progress: Progress) -> dict[str, Any]:
        parts: list[str] = []
        body: dict[str, Any] = {}
        finish_reason = None
        done = False
        async for line in resp.aiter_lines():
            line = line.strip()
            if not line.startswith("data:"):
                continue  # komentar keep-alive (`: ...`), `event:`, baris kosong
            data = line[5:].strip()
            if data == "[DONE]":
                done = True
                break
            try:
                chunk = json.loads(data)
            except ValueError as exc:
                raise TransientLLMError(f"chunk stream tidak valid: {data[:200]!r}") from exc
            if not isinstance(chunk, dict):
                raise TransientLLMError(f"chunk stream bukan objek: {data[:200]!r}")
            if chunk.get("error"):
                raise TransientLLMError(f"backend mengirim error di tengah stream: {str(chunk['error'])[:300]}")
            for key in ("id", "model", "provider", "system_fingerprint"):
                if chunk.get(key) is not None:
                    body[key] = chunk[key]
            if chunk.get("usage"):
                body["usage"] = chunk["usage"]
            for choice in chunk.get("choices") or []:
                if choice.get("index", 0) != 0:
                    continue
                piece = (choice.get("delta") or {}).get("content")
                if isinstance(piece, str):
                    parts.append(piece)
                    progress.new += piece
                if choice.get("finish_reason") is not None:
                    finish_reason = choice["finish_reason"]
        if not done and finish_reason is None:
            raise TransientLLMError("stream terputus sebelum selesai (tanpa finish_reason / [DONE])")
        body["choices"] = [{"index": 0, "finish_reason": finish_reason,
                            "message": {"role": "assistant", "content": "".join(parts)}}]
        body["object"] = "chat.completion"
        return body

    async def _call_once(self, payload: dict[str, Any], progress: Progress) -> dict[str, Any]:
        if payload.get("stream"):
            body = await self._post_stream(payload, progress)
        else:
            resp = await self._post("/v1/chat/completions", payload)
            try:
                body = resp.json()
            except ValueError as exc:
                raise TransientLLMError(f"respons llama.cpp tidak valid: {exc!r}") from exc
        try:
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
                raise LengthExhaustedError(
                    f"max_tokens ({payload.get('max_tokens')}) habis sebelum model menulis jawaban "
                    f"(completion_tokens={(body.get('usage') or {}).get('completion_tokens')}, kemungkinan "
                    "terpakai untuk reasoning); naikkan params.max_tokens"
                )
            raise EmptyReplyError(f"model mengembalikan jawaban kosong (finish_reason={choice.get('finish_reason')})")
        return body

    async def _with_retry(self, call: Any) -> tuple[Any, int]:
        last_attempt = 0

        async def attempt(n: int) -> Any:
            nonlocal last_attempt
            last_attempt = n
            with log_context(llm_attempt=n):
                return await call()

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
        return body, last_attempt

    async def _extend(self, payload: dict[str, Any], progress: Progress, *, resume: bool = False) -> dict[str, Any]:
        """Satu permintaan yang meneruskan `progress.text` (kosong = dari awal) dan menambahkan hasilnya ke sana.

        `resume`: teksnya dari percobaan yang gagal, jadi boleh diulang dari awal bila tidak bisa diteruskan.
        """
        progress.kept, progress.new = progress.text, ""
        progress.fresh = not progress.kept or (resume and len(progress.kept) < 40)
        while True:
            messages = payload["messages"]
            if not progress.fresh:
                messages = messages + self._continue_messages(_whole_lines(progress.kept))
            try:
                body = await self._call_once({**payload, "messages": messages}, progress)
            except WorkerError as exc:
                stuck = isinstance(exc, EmptyReplyError) or getattr(exc, "status", None) in (400, 413, 422)
                if not (resume and stuck) or progress.fresh:
                    raise
                # Konteks penuh, format ditolak, atau teksnya ternyata sudah selesai. `kept` tetap ada bila ini gagal.
                log.warning("jawaban lama tidak bisa diteruskan, ulang dari awal", extra={"chars": len(progress.kept)})
                metrics.LLM_CONTINUATIONS.labels("restarted").inc()
                progress.new, progress.fresh = "", True
                continue
            progress.finish(body["choices"][0]["message"]["content"])
            return body

    async def chat(self, job: JobRequest, progress: Progress | None = None) -> LLMResponse:
        """`progress` berisi jawaban setengah jadi yang harus diteruskan, dan tetap terisi bila panggilan ini gagal."""
        progress = progress if progress is not None else Progress()
        payload = self.build_payload(job)
        if progress.text:
            log.info("meneruskan jawaban percobaan sebelumnya", extra={"chars": len(progress.text)})
            metrics.LLM_CONTINUATIONS.labels("resumed").inc()
        body, last_attempt = await self._with_retry(lambda: self._extend(payload, progress, resume=True))
        finish, usage = body["choices"][0].get("finish_reason"), body.get("usage")
        rounds = 0
        while finish == "length" and rounds < self._s.llm_continue_max:
            rounds += 1
            try:
                more, _ = await self._with_retry(lambda: self._extend(payload, progress))
            except WorkerError as exc:  # konteks penuh / kosong / backend gagal: kembalikan yang sudah ada
                metrics.LLM_CONTINUATIONS.labels("failed").inc()
                log.warning("lanjutan jawaban terpotong gagal", extra={"round": rounds, "error": str(exc)})
                break
            metrics.LLM_CONTINUATIONS.labels("ok").inc()
            finish = more["choices"][0].get("finish_reason")
            usage = _sum_usage(usage, more.get("usage"))
        if rounds:
            log.info("jawaban terpotong dilanjutkan", extra={"rounds": rounds, "finish_reason": finish})
        return LLMResponse(
            content=progress.text,
            model=body.get("model"),
            finish_reason=finish,
            usage=usage,
            attempts=last_attempt,
            raw=body,
        )

    def _continue_messages(self, partial: str) -> list[dict[str, str]]:
        msgs = [{"role": "assistant", "content": partial}]
        if self._s.llm_continue_mode == "user":
            msgs.append({"role": "user", "content": CONTINUE_PROMPT.format(tail=partial[-80:])})
        return msgs

    async def _embed_once(self, payload: dict[str, Any]) -> dict[str, Any]:
        resp = await self._post("/v1/embeddings", payload)
        expected = len(payload["input"])
        try:
            body = resp.json()
            items = sorted(body["data"], key=lambda d: d.get("index", 0))
            vectors = [[float(x) for x in item["embedding"]] for item in items]
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            # Mis. llama-server tanpa --pooling (vektor per token, list bersarang) atau bukan --embedding.
            raise PermanentJobError(f"respons /v1/embeddings tidak valid (cek --embedding/--pooling): {exc!r}") \
                from exc
        if len(vectors) != expected:
            raise TransientLLMError(f"/v1/embeddings mengembalikan {len(vectors)} vektor untuk {expected} input")
        dims = {len(v) for v in vectors}
        if len(dims) != 1 or 0 in dims:
            raise PermanentJobError(f"dimensi vektor embedding tidak seragam/kosong: {sorted(dims)}")
        body["_vectors"] = vectors
        return body

    async def embeddings(self, job: JobRequest) -> EmbeddingResponse:
        """`POST /v1/embeddings` (llama-server `--embedding`): satu vektor per teks `job.input`."""
        payload = {"model": job.model or self._s.llm_model, "input": list(job.input or [])}
        body, last_attempt = await self._with_retry(lambda: self._embed_once(payload))
        return EmbeddingResponse(vectors=body["_vectors"], model=body.get("model"), usage=body.get("usage"),
                                 attempts=last_attempt)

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

    async def processing_slots(self) -> int | None:
        """Jumlah slot llama.cpp yang sedang `is_processing` (`GET /slots`). None = tidak terbaca."""
        try:
            resp = await self._client.get("/slots", timeout=self._s.llm_connect_timeout)
            if resp.status_code != 200:
                return None
            data = resp.json()
        except Exception:
            return None
        if not isinstance(data, list):
            return None
        return sum(1 for slot in data if isinstance(slot, dict) and slot.get("is_processing"))

    async def health_check(self) -> bool:
        """`GET LLM_HEALTH_PATH` → 200 jika backend siap (llama.cpp `/health`: 503 saat loading)."""
        try:
            resp = await self._client.get(self._s.llm_health_path, timeout=self._s.llm_connect_timeout)
            return resp.status_code == 200
        except httpx.HTTPError:
            return False
