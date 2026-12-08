"""Tujuan hasil job: file JSON (atomik) dan/atau subject NATS `jobs.ai.completed`.

`deliver` mengembalikan lokasi hasil (`file`, `subject`, `stream_seq`) agar hasil yang terlalu besar untuk KV
bisa dirujuk (`ResultRef`) dan dibaca ulang lewat `load` saat redelivery.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import tempfile
from pathlib import Path
from typing import Any, Protocol

from pydantic import ValidationError

from .config import Settings
from .models import JobResult, ResultRef

log = logging.getLogger(__name__)


Location = dict[str, Any]  # {"file": path} / {"subject": s, "stream_seq": n}


class ResultSink(Protocol):
    async def deliver(self, result: JobResult) -> Location | None: ...


class JetStreamPublisher(Protocol):
    async def publish(self, subject: str, payload: bytes = b"", timeout: float | None = None,
                      stream: str | None = None, headers: dict | None = None): ...


def _parse_result(raw: bytes | str, ref: ResultRef) -> JobResult | None:
    """Hasil dari sink, hanya bila isinya cocok dengan sha256 di referensi."""
    try:
        result = JobResult.model_validate_json(raw)
    except ValidationError as exc:
        log.error("hasil di sink tidak terbaca", extra={"error": repr(exc)[:300]})
        return None
    if hashlib.sha256(result.model_dump_json().encode()).hexdigest() != ref.sha256:
        log.error("hasil di sink tidak cocok dengan sha256 referensi", extra={"job_id": result.job_id})
        return None
    return result


class FileSink:
    """Tulis `<dir>/<job_id>.json` secara atomik (tmp → fsync → rename).

    Menulis ulang job yang sama aman (idempotent overwrite).
    """

    def __init__(self, directory: str | os.PathLike[str]) -> None:
        self.dir = Path(directory)

    def _write(self, result: JobResult) -> Path:
        self.dir.mkdir(parents=True, exist_ok=True)
        target = self.dir / f"{result.job_id}.json"
        fd, tmp = tempfile.mkstemp(prefix=f".{result.job_id}.", suffix=".tmp", dir=self.dir)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(result.model_dump_json(indent=2))
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, target)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise
        return target

    async def deliver(self, result: JobResult) -> Location:
        path = await asyncio.to_thread(self._write, result)
        log.debug("hasil ditulis ke file", extra={"path": str(path)})
        return {"file": str(path)}

    async def load(self, ref: ResultRef) -> JobResult | None:
        if not ref.file:
            return None
        try:
            raw = await asyncio.to_thread(Path(ref.file).read_bytes)
        except OSError as exc:
            log.warning("file hasil tidak terbaca", extra={"path": ref.file, "error": repr(exc)})
            return None
        return _parse_result(raw, ref)


class NatsSink:
    """Publish ke JetStream dan tunggu PubAck. `Nats-Msg-Id=job_id` → dedup saat redelivery."""

    def __init__(self, js: JetStreamPublisher, subject: str, timeout: float, stream: str | None = None) -> None:
        self._js = js
        self._subject = subject
        self._timeout = timeout
        self._stream = stream

    async def deliver(self, result: JobResult) -> Location:
        ack = await self._js.publish(
            self._subject,
            result.model_dump_json().encode(),
            timeout=self._timeout,
            headers={"Nats-Msg-Id": f"result-{result.job_id}"},
        )
        seq = getattr(ack, "seq", None)
        log.debug("hasil dipublish", extra={"subject": self._subject, "seq": seq,
                                            "duplicate": getattr(ack, "duplicate", None)})
        return {"subject": self._subject, "stream_seq": seq}

    async def load(self, ref: ResultRef) -> JobResult | None:
        get_msg = getattr(self._js, "get_msg", None)
        if ref.stream_seq is None or self._stream is None or get_msg is None:
            return None
        try:
            msg = await get_msg(self._stream, seq=ref.stream_seq)
        except Exception as exc:  # pesan sudah hilang (limit/TTL stream) atau NATS putus
            log.warning("pesan hasil tidak terbaca dari stream", extra={"seq": ref.stream_seq, "error": repr(exc)})
            return None
        return _parse_result(msg.data, ref)


class MultiSink:
    def __init__(self, sinks: list[ResultSink]) -> None:
        if not sinks:
            raise ValueError("minimal satu sink")
        self._sinks = sinks

    async def deliver(self, result: JobResult) -> Location:
        # Berurutan: file dulu (lokal, murah), lalu NATS. Error apa pun diteruskan → nak.
        where: Location = {}
        for sink in self._sinks:
            where.update(await sink.deliver(result) or {})
        return where

    async def load(self, ref: ResultRef) -> JobResult | None:
        """Baca ulang hasil dari sink pertama yang masih punya salinan utuh (file dulu, lalu stream)."""
        for sink in self._sinks:
            loader = getattr(sink, "load", None)
            result = await loader(ref) if loader is not None else None
            if result is not None:
                return result
        return None


def build_sink(settings: Settings, js: JetStreamPublisher) -> MultiSink:
    sinks: list[ResultSink] = []
    if settings.writes_file:
        sinks.append(FileSink(settings.output_dir))
    if settings.publishes_nats:
        sinks.append(NatsSink(js, settings.nats_completed_subject, settings.nats_publish_timeout,
                              stream=settings.nats_stream))
    return MultiSink(sinks)
