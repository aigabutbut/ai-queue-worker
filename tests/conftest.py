from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest
from nats.js.errors import BadRequestError, KeyNotFoundError, KeyWrongLastSequenceError

from ai_common.events import EventPublisher
from ai_worker.alerter import TelegramAlerter
from ai_worker.config import Settings
from ai_worker.dlq import DeadLetterPublisher
from ai_worker.llm_client import EmbeddingResponse, LLMResponse
from ai_worker.processor import JobProcessor
from ai_worker.sinks import FileSink, MultiSink, NatsSink
from ai_worker.state import JobStateStore


def make_settings(**overrides: Any) -> Settings:
    base: dict[str, Any] = {
        "worker_id": "test-worker",
        "nats_ack_wait": 20,
        "nats_nak_delay_base": 1,
        "llm_queue_timeout": 1,
        "job_timeout": 2,
        "llm_backoff_base": 0,
        "llm_backoff_max": 0,
        "metrics_port": 0,
        "output_mode": "both",
    }
    base.update(overrides)
    return Settings(_env_file=None, **base)


@pytest.fixture
def settings(tmp_path) -> Settings:
    return make_settings(output_dir=str(tmp_path / "results"))


class FakeMsg:
    def __init__(self, payload: Any, *, num_delivered: int = 1, stream_seq: int = 1,
                 subject: str = "jobs.ai.process") -> None:
        self.data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        self.subject = subject
        self._md = SimpleNamespace(num_delivered=num_delivered, sequence=SimpleNamespace(stream=stream_seq))
        self.actions: list[tuple[str, Any]] = []
        self.in_progress_count = 0

    @property
    def metadata(self):
        return self._md

    async def ack(self) -> None:
        self.actions.append(("ack", None))

    async def nak(self, delay: float | None = None) -> None:
        self.actions.append(("nak", delay))

    async def term(self) -> None:
        self.actions.append(("term", None))

    async def in_progress(self) -> None:
        self.in_progress_count += 1

    @property
    def final(self) -> str | None:
        return self.actions[-1][0] if self.actions else None


@dataclass
class _Entry:
    value: bytes
    revision: int


class FakeKV:
    """Meniru semantik JetStream KV (revisi global, CAS)."""

    def __init__(self) -> None:
        self.data: dict[str, _Entry] = {}
        self._seq = 0

    def _next(self) -> int:
        self._seq += 1
        return self._seq

    async def get(self, key: str) -> _Entry:
        if key not in self.data:
            raise KeyNotFoundError
        return self.data[key]

    async def create(self, key: str, value: bytes) -> int:
        if key in self.data:
            raise KeyWrongLastSequenceError(description="key exists")
        rev = self._next()
        self.data[key] = _Entry(value, rev)
        return rev

    async def update(self, key: str, value: bytes, last: int | None = None) -> int:
        cur = self.data.get(key)
        if cur is None or cur.revision != last:
            raise KeyWrongLastSequenceError(description="wrong last sequence")
        rev = self._next()
        self.data[key] = _Entry(value, rev)
        return rev

    async def put(self, key: str, value: bytes) -> int:
        rev = self._next()
        self.data[key] = _Entry(value, rev)
        return rev

    async def delete(self, key: str, last: int | None = None) -> bool:
        cur = self.data.get(key)
        if cur is None or (last is not None and cur.revision != last):
            # seperti nats-server + nats-py asli: delete(last=) basi = BadRequestError 10071
            raise BadRequestError(code=400, err_code=10071, description="wrong last sequence")
        del self.data[key]  # disederhanakan: tombstone = key tidak ada
        return True


@dataclass
class FakeJS:
    published: list[tuple[str, bytes, dict | None]] = field(default_factory=list)
    fail_subjects: set[str] = field(default_factory=set)

    async def publish(self, subject: str, payload: bytes = b"", timeout: float | None = None,
                      stream: str | None = None, headers: dict | None = None):
        if subject in self.fail_subjects:
            raise TimeoutError("nats: timeout")
        self.published.append((subject, payload, headers))
        return SimpleNamespace(seq=len(self.published), duplicate=False)

    async def get_msg(self, stream: str, seq: int):
        if not 1 <= seq <= len(self.published):
            raise KeyError(f"no message {seq} in {stream}")
        return SimpleNamespace(data=self.published[seq - 1][1])

    def on(self, subject: str) -> list[dict]:
        return [json.loads(p) for s, p, _ in self.published if s == subject]


class FakeLLM:
    """Menjalankan antrean perilaku: LLMResponse | Exception | coroutine factory."""

    def __init__(self, *behaviours: Any) -> None:
        self.behaviours = list(behaviours)
        self.calls = 0
        self.healthy = True
        self.processing: list[int] | None = None  # jawaban berurutan GET /slots (slot is_processing)

    async def health_check(self) -> bool:
        return self.healthy

    async def processing_slots(self) -> int | None:
        if self.processing is None:
            return None
        return self.processing.pop(0) if self.processing else 0

    async def chat(self, job, progress=None) -> LLMResponse:
        self.calls += 1
        self.progress = progress
        b = self.behaviours.pop(0) if self.behaviours else ok_response()
        if isinstance(b, BaseException):
            raise b
        if callable(b):
            return await b()
        return b

    async def embeddings(self, job) -> EmbeddingResponse:
        self.calls += 1
        b = self.behaviours.pop(0) if self.behaviours else embed_response(len(job.input or []))
        if isinstance(b, BaseException):
            raise b
        if callable(b):
            return await b()
        return b


def embed_response(n: int = 2, dim: int = 4) -> EmbeddingResponse:
    return EmbeddingResponse(vectors=[[float(i) + j / 10 for j in range(dim)] for i in range(n)],
                             model="embed-model", usage={"prompt_tokens": n}, attempts=1)


def ok_response(text: str = "halo") -> LLMResponse:
    return LLMResponse(content=text, model="test-model", finish_reason="stop",
                       usage={"total_tokens": 3}, attempts=1)


@dataclass
class Harness:
    processor: JobProcessor
    kv: FakeKV
    js: FakeJS
    llm: FakeLLM
    alerter: TelegramAlerter
    store: JobStateStore


@pytest.fixture
def make_harness(settings):
    def _make(*behaviours: Any, settings_obj: Settings | None = None, js: FakeJS | None = None,
              semaphore: asyncio.Semaphore | None = None, clock: Any = None,
              slot_pool: Any = None, quota: Any = None, handoff_js: Any = None,
              kv: FakeKV | None = None) -> Harness:
        s = settings_obj or settings
        kv, fjs, llm = kv or FakeKV(), js or FakeJS(), FakeLLM(*behaviours)
        alerter = TelegramAlerter(s)
        store = JobStateStore(kv)
        sink = MultiSink([FileSink(s.output_dir), NatsSink(fjs, s.nats_completed_subject, 1, stream=s.nats_stream)])
        proc = JobProcessor(s, store=store, llm=llm, sink=sink,
                            dlq=DeadLetterPublisher(fjs, s.nats_dlq_subject, 1),
                            alerter=alerter, llm_semaphore=semaphore, slot_pool=slot_pool, quota=quota,
                            handoff_js=handoff_js,
                            events=EventPublisher(fjs, enabled=s.events_enabled, source="ai_worker",
                                                  worker_id=s.worker_id, backend_id=s.backend_id),
                            **({"clock": clock} if clock is not None else {}))
        return Harness(proc, kv, fjs, llm, alerter, store)

    return _make


def job(job_id: str = "job-1", **extra: Any) -> dict:
    return {"job_id": job_id, "prompt": "Apa itu NATS?", **extra}
