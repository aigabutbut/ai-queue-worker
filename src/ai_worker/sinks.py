"""Tujuan hasil job: file JSON (atomik) dan/atau subject NATS `jobs.ai.completed`."""

from __future__ import annotations

import asyncio
import logging
import os
import tempfile
from pathlib import Path
from typing import Protocol

from .config import Settings
from .models import JobResult

log = logging.getLogger(__name__)


class ResultSink(Protocol):
    async def deliver(self, result: JobResult) -> None: ...


class JetStreamPublisher(Protocol):
    async def publish(self, subject: str, payload: bytes = b"", timeout: float | None = None,
                      stream: str | None = None, headers: dict | None = None): ...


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

    async def deliver(self, result: JobResult) -> None:
        path = await asyncio.to_thread(self._write, result)
        log.debug("hasil ditulis ke file", extra={"path": str(path)})


class NatsSink:
    """Publish ke JetStream dan tunggu PubAck. `Nats-Msg-Id=job_id` → dedup saat redelivery."""

    def __init__(self, js: JetStreamPublisher, subject: str, timeout: float) -> None:
        self._js = js
        self._subject = subject
        self._timeout = timeout

    async def deliver(self, result: JobResult) -> None:
        ack = await self._js.publish(
            self._subject,
            result.model_dump_json().encode(),
            timeout=self._timeout,
            headers={"Nats-Msg-Id": f"result-{result.job_id}"},
        )
        log.debug("hasil dipublish", extra={"subject": self._subject, "seq": getattr(ack, "seq", None),
                                            "duplicate": getattr(ack, "duplicate", None)})


class MultiSink:
    def __init__(self, sinks: list[ResultSink]) -> None:
        if not sinks:
            raise ValueError("minimal satu sink")
        self._sinks = sinks

    async def deliver(self, result: JobResult) -> None:
        # Berurutan: file dulu (lokal, murah), lalu NATS. Error apa pun diteruskan → nak.
        for sink in self._sinks:
            await sink.deliver(result)


def build_sink(settings: Settings, js: JetStreamPublisher) -> MultiSink:
    sinks: list[ResultSink] = []
    if settings.writes_file:
        sinks.append(FileSink(settings.output_dir))
    if settings.publishes_nats:
        sinks.append(NatsSink(js, settings.nats_completed_subject, settings.nats_publish_timeout))
    return MultiSink(sinks)
