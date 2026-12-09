"""Event job `ai.events.job.<status>` (Langkah 8a-2, ADR 0001 §2).

Pola yang ditiru: CloudEvents (envelope kecil: id/type/time/source, data minimal) dan event history ala
Temporal/Argo. Event BUKAN sumber kebenaran (itu KV `AI_JOB_STATE`); event untuk pengamat (Supervisor, ALC,
dashboard). Karena itu publish **best-effort**: error ditelan (log + metrik), dibatasi `timeout`, dan dipanggil
SESUDAH ack/nak/term (event `started`: sesudah klaim) sehingga tidak pernah mengubah hasil job.

`event_id` = `<job_id>:<kind>:<status>:<attempt>` juga dipakai sebagai `Nats-Msg-Id`, jadi publish ulang dalam
`duplicate_window` stream dibuang server dan konsumen bisa dedup. `kind` wajib ikut: setelah hand-off eskalasi
attempt mulai ulang di rute cloud, sehingga tanpa `kind` event `started` cloud sama dengan milik rute lokal dan
dibuang sebagai duplikat (v3.7.0).
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from typing import Any, Literal

from nats.js.api import DiscardPolicy, StorageType
from nats.js.errors import NotFoundError
from prometheus_client import Counter
from pydantic import BaseModel, ConfigDict, Field

log = logging.getLogger(__name__)

EventStatus = Literal["started", "completed", "failed", "retry", "escalated", "cancelled"]
Source = Literal["ai_worker", "agent_runner"]

EVENTS_STREAM_SUBJECTS = ["ai.events.>"]
EVENTS_MAX_AGE_S = 7 * 24 * 3600
EVENTS_MAX_BYTES = 1 << 30

EVENTS_PUBLISHED = Counter("ai_events_published_total", "Event job yang terbit", ["status"])
EVENTS_FAILED = Counter("ai_events_publish_failed_total", "Event job yang gagal terbit (job tidak terpengaruh)",
                        ["status"])


def utcnow() -> datetime:
    return datetime.now(UTC)


class JobEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    event_id: str
    job_id: str
    status: EventStatus
    source: Source
    worker_id: str
    attempt: int = Field(ge=0)
    ts: datetime = Field(default_factory=utcnow)
    kind: str | None = None
    backend_id: str | None = None
    duration_ms: int | None = None
    reason: str | None = None
    model: str | None = None
    escalated_from: str | None = None
    to_kind: str | None = None


class EventPublisher:
    def __init__(self, js: Any, *, enabled: bool, source: Source, worker_id: str, backend_id: str | None = None,
                 prefix: str = "ai.events.job", timeout: float = 2.0) -> None:
        self._js = js
        self.enabled = enabled and js is not None
        self._source = source
        self._worker_id = worker_id
        self._backend_id = backend_id
        self._prefix = prefix
        self._timeout = timeout

    @classmethod
    def disabled(cls) -> EventPublisher:
        return cls(None, enabled=False, source="ai_worker", worker_id="-")

    async def emit(self, status: EventStatus, *, job_id: str | None, attempt: int, **fields: Any) -> None:
        if not self.enabled or not job_id:
            return
        try:
            event_id = f"{job_id}:{fields.get('kind') or '-'}:{status}:{attempt}"
            event = JobEvent(event_id=event_id, job_id=job_id, status=status,
                             source=self._source, worker_id=self._worker_id, attempt=attempt,
                             backend_id=fields.pop("backend_id", self._backend_id), **fields)
            await asyncio.wait_for(
                self._js.publish(f"{self._prefix}.{status}", event.model_dump_json(exclude_none=True).encode(),
                                 timeout=self._timeout, headers={"Nats-Msg-Id": event.event_id}),
                self._timeout + 1)
        except Exception as exc:  # best-effort: job tidak boleh terpengaruh
            EVENTS_FAILED.labels(status).inc()
            log.warning("event job gagal terbit", extra={"status": status, "error": repr(exc)})
            return
        EVENTS_PUBLISHED.labels(status).inc()


async def ensure_events_stream(js: Any, name: str = "AI_EVENTS") -> bool:
    """Buat stream event bila belum ada (True). Stream yang sudah ada tidak pernah diubah (False)."""
    try:
        await js.stream_info(name)
        return False
    except NotFoundError:
        pass
    await js.add_stream(name=name, subjects=list(EVENTS_STREAM_SUBJECTS), storage=StorageType.FILE,
                        max_age=EVENTS_MAX_AGE_S, max_bytes=EVENTS_MAX_BYTES, discard=DiscardPolicy.OLD,
                        duplicate_window=120)
    log.info("stream event dibuat", extra={"stream": name})
    return True
