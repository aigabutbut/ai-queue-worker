"""E2E Langkah 4 (V3): gateway merutekan per `kind`, dua rute berbagi satu backend (slot pool).

Fake llama.cpp dengan `/slots` = 1 slot. Stack sendiri agar tidak berebut pesan dengan modul E2E lain.
Jalankan: pytest -m e2e
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import nats
import pytest
import pytest_asyncio

from e2e_stack import Stack, WorkerProc, find_nats_server, free_port, wait_for

NATS_BIN = find_nats_server()
BACKEND = "shared-gpu"
ROUTES = {
    "general": {"subject": "jobs.ai.process", "backend_id": BACKEND},
    "coding": {"subject": "jobs.ai.kind.coding", "backend_id": BACKEND},
    "analysis": {"subject": "jobs.ai.kind.analysis", "backend_id": BACKEND},
}

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(NATS_BIN is None, reason="nats-server tidak ditemukan (set NATS_SERVER_BIN)"),
]


@dataclass
class Bus:
    nc: nats.NATS
    completed: list[dict] = field(default_factory=list)
    dlq: list[dict] = field(default_factory=list)

    def done(self, job_id: str) -> list[dict]:
        return [c for c in self.completed if c["job_id"] == job_id]


@pytest.fixture(scope="module")
def stack(tmp_path_factory) -> Stack:
    s = Stack(tmp_path_factory.mktemp("e2e-routes"), NATS_BIN, llama_slots=1)  # type: ignore[arg-type]
    s.start()
    yield s
    s.stop()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def bus(stack: Stack) -> AsyncIterator[Bus]:
    nc = await nats.connect(stack.nats_url)
    b = Bus(nc=nc)

    async def on_completed(msg) -> None:
        b.completed.append(json.loads(msg.data))

    async def on_dlq(msg) -> None:
        b.dlq.append(json.loads(msg.data))

    await nc.subscribe("jobs.ai.completed", cb=on_completed)
    await nc.subscribe("jobs.ai.dlq", cb=on_dlq)
    yield b
    await nc.drain()


def route_worker(stack: Stack, kind: str) -> WorkerProc:
    return stack.start_worker(
        f"route-{kind}", WORKER_ID=f"route-{kind}", METRICS_PORT=str(free_port()),
        ALIVE_FILE=str(stack.workdir / f"route-{kind}.alive"), REGISTRY_INTERVAL="1",
        NATS_SUBJECT=ROUTES[kind]["subject"], NATS_DURABLE=f"route-{kind}", WORKER_ROUTE=kind,
        ROUTES_JSON=json.dumps(ROUTES), SLOT_POOL_ENABLED="true", BACKEND_ID=BACKEND, SLOT_POLL_INTERVAL="0.2",
        SLOT_IDLE_BACKOFF="0.3")


async def test_gateway_routes_kinds_to_their_workers_sharing_one_slot(stack: Stack, bus: Bus) -> None:
    coding, analysis = route_worker(stack, "coding"), route_worker(stack, "analysis")
    assert await coding.wait_ready(), coding.log
    assert await analysis.wait_ready(), analysis.log
    gw = stack.start_gateway(ROUTES_JSON=json.dumps(ROUTES))
    assert await gw.wait_ready(marker="gateway siap"), gw.log

    status, body = await asyncio.to_thread(stack.gateway, "GET", "/v1/routes")
    assert status == 200 and {r["kind"] for r in body["routes"]} == set(ROUTES)
    status, body = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs",
                                           {"job_id": "r-bad", "prompt": "x", "kind": "gambar"})
    assert status == 400 and "tidak dikenal" in body["error"]

    stack.llama_reset_max()
    ids = {kind: [f"r-{kind}-{i}" for i in range(4)] for kind in ("coding", "analysis")}
    for kind, jids in ids.items():
        for jid in jids:
            status, _ = await asyncio.to_thread(stack.gateway, "POST", "/v1/jobs",
                                                {"job_id": jid, "prompt": f"SLOW:0.3:{jid}", "kind": kind})
            assert status == 202
    all_ids = [j for jids in ids.values() for j in jids]
    assert await wait_for(lambda: all(bus.done(j) for j in all_ids), 60), coding.log + analysis.log

    for kind, jids in ids.items():
        assert {bus.done(j)[0]["worker_id"] for j in jids} == {f"route-{kind}"}, kind
    assert stack.llama_stats()["max_active"] == 1  # dua rute, satu backend, satu slot

    # Publish langsung ke subject rute lain (melewati gateway) → DLQ wrong_route, tanpa inference.
    js = bus.nc.jetstream()
    await js.publish("jobs.ai.kind.coding", json.dumps(
        {"schema_version": 2, "job_id": "r-wrong", "prompt": "SLOW:0.1:r-wrong", "kind": "analysis"}).encode())
    assert await wait_for(lambda: any(d["job_id"] == "r-wrong" for d in bus.dlq), 20), coding.log
    letter = next(d for d in bus.dlq if d["job_id"] == "r-wrong")
    assert letter["reason"] == "wrong_route" and stack.llama_calls("SLOW:0.1:r-wrong") == 0

    for w in (coding, analysis, gw):
        w.terminate()
    for w in (coding, analysis, gw):
        assert await w.wait_exit(30) == 0, w.log


async def test_worker_route_mismatch_fails_startup(stack: Stack) -> None:
    w = stack.start_worker("route-mismatch", WORKER_ID="route-mismatch", METRICS_PORT=str(free_port()),
                           NATS_SUBJECT="jobs.ai.process", NATS_DURABLE="route-mismatch", WORKER_ROUTE="coding",
                           ROUTES_JSON=json.dumps(ROUTES))
    assert await w.wait_exit(30) == 1
    assert "WORKER_ROUTE" in w.log
