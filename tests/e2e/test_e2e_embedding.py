"""E2E Langkah 5 (V3): job embedding lewat gateway sampai `completed`; hasil besar tidak merusak KV.

Worker memakai KV_MAX_RESULT_BYTES=1024 agar hasil embedding besar melewati jalur sink-dulu + `result_ref`.
Stack sendiri agar tidak berebut pesan dengan modul E2E lain. Jalankan: pytest -m e2e
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import nats
import pytest
import pytest_asyncio

from e2e_stack import Stack, WorkerProc, find_nats_server, wait_for

NATS_BIN = find_nats_server()

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(NATS_BIN is None, reason="nats-server tidak ditemukan (set NATS_SERVER_BIN)"),
]


@dataclass
class Bus:
    nc: nats.NATS
    completed: list[dict] = field(default_factory=list)

    def done(self, job_id: str) -> list[dict]:
        return [c for c in self.completed if c["job_id"] == job_id]


@pytest.fixture(scope="module")
def stack(tmp_path_factory) -> Stack:
    s = Stack(tmp_path_factory.mktemp("e2e-embed"), NATS_BIN)  # type: ignore[arg-type]
    s.start()
    yield s
    s.stop()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def bus(stack: Stack) -> AsyncIterator[Bus]:
    nc = await nats.connect(stack.nats_url)
    b = Bus(nc=nc)

    async def on_completed(msg) -> None:
        b.completed.append(json.loads(msg.data))

    await nc.subscribe("jobs.ai.completed", cb=on_completed)
    yield b
    await nc.drain()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def services(stack: Stack) -> AsyncIterator[tuple[WorkerProc, WorkerProc]]:
    w = stack.start_worker("embed-worker", KV_MAX_RESULT_BYTES="1024")
    assert await w.wait_ready(), w.log
    g = stack.start_gateway(KV_MAX_RESULT_BYTES="1024")
    assert await g.wait_ready(marker="gateway siap"), g.log
    yield w, g
    for p in (w, g):
        p.terminate()


async def submit(stack: Stack, body: dict, wait: int = 30) -> tuple[int, dict]:
    return await asyncio.to_thread(stack.gateway, "POST", f"/v1/jobs?wait={wait}", body)


async def test_small_embedding_completes_with_correct_dim(stack: Stack, bus: Bus, services) -> None:
    status, body = await submit(stack, {"job_id": "emb-small", "task": "embedding", "input": ["DIM:4:a", "b"]})
    assert status == 200 and body["status"] == "completed", body
    r = body["result"]
    assert r["output_type"] == "embedding" and r["dim"] == 4 and len(r["embedding"]) == 2
    assert body["result_stored"] is True and "result_ref" not in body
    assert await wait_for(lambda: bus.done("emb-small"), 10)


async def test_big_embedding_uses_sink_first_and_kv_stays_small(stack: Stack, bus: Bus, services) -> None:
    texts = ["DIM:64:x0"] + [f"teks {i}" for i in range(1, 64)]
    status, body = await submit(stack, {"job_id": "emb-big", "task": "embedding", "input": texts})
    assert status == 200 and body["status"] == "completed", body
    assert body["result_stored"] is False and body["result_ref"]["stream_seq"] is not None
    r = body["result"]  # dibaca gateway dari stream lewat result_ref
    assert r["dim"] == 64 and len(r["embedding"]) == 64

    kv = await bus.nc.jetstream().key_value("AI_JOB_STATE")
    raw = (await kv.get("emb-big")).value
    assert len(raw) < 1024 and json.loads(raw)["result"] is None  # KV tidak menyimpan vektor
    on_disk = json.loads((stack.results_dir / "emb-big.json").read_text())
    assert on_disk["embedding"] == r["embedding"]
    assert await wait_for(lambda: bus.done("emb-big"), 10)

    # Redelivery job yang sama (Nats-Msg-Id beda → bukan dedup stream): hasil dikirim ulang dari sink,
    # tanpa inference ulang.
    await bus.nc.jetstream().publish("jobs.ai.process", json.dumps(
        {"schema_version": 2, "job_id": "emb-big", "task": "embedding", "input": texts}).encode(),
        headers={"Nats-Msg-Id": "emb-big-again"})
    assert await wait_for(lambda: len(bus.done("emb-big")) >= 2, 20), services[0].log
    assert bus.done("emb-big")[1]["embedding"] == r["embedding"]
    assert stack.llama_calls("EMB:DIM:64:x0") == 1
