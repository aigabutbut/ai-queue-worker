"""E2E slot pool (Langkah 2): concurrency backend dibatasi lintas instance, fairness, SIGKILL, partisi.

Fake llama.cpp dengan `/slots` = 1 slot. Stack sendiri agar tidak berebut pesan dengan modul E2E lain.
Jalankan: pytest -m e2e
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import nats
import pytest
import pytest_asyncio
from nats.js import JetStreamContext

from e2e_stack import Stack, WorkerProc, find_nats_server, free_port, wait_for
from tcp_proxy import TcpProxy

NATS_BIN = find_nats_server()
BACKEND = "fake-llama"

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(NATS_BIN is None, reason="nats-server tidak ditemukan (set NATS_SERVER_BIN)"),
]


@dataclass
class Bus:
    js: JetStreamContext
    completed: list[dict] = field(default_factory=list)

    async def publish(self, job_id: str, prompt: str, subject: str = "jobs.ai.process") -> None:
        await self.js.publish(subject, json.dumps({"job_id": job_id, "prompt": prompt}).encode())

    async def kv(self, bucket: str, key: str) -> bytes:
        return (await (await self.js.key_value(bucket)).get(key)).value

    def completed_for(self, job_id: str) -> list[dict]:
        return [c for c in self.completed if c["job_id"] == job_id]


@pytest.fixture(scope="module")
def stack(tmp_path_factory) -> Stack:
    s = Stack(tmp_path_factory.mktemp("e2e-slots"), NATS_BIN, llama_slots=1)  # type: ignore[arg-type]
    s.start()
    yield s
    s.stop()


def start(stack: Stack, name: str, **extra: str) -> WorkerProc:
    env = dict(WORKER_ID=name, METRICS_PORT=str(free_port()), ALIVE_FILE=str(stack.workdir / f"{name}.alive"),
               REGISTRY_INTERVAL="1", SLOT_POOL_ENABLED="true", BACKEND_ID=BACKEND, SLOT_POLL_INTERVAL="0.2",
               SLOT_IDLE_BACKOFF="0.5", WORKER_CONCURRENCY="2", LLM_MAX_CONCURRENCY="2")
    env.update(extra)
    return stack.start_worker(name, **env)


async def stop_all(*workers: WorkerProc) -> None:
    for w in workers:
        w.terminate()
    for w in workers:
        assert await w.wait_exit(30) == 0, w.log


def done_by(w: WorkerProc) -> int:
    return sum(1 for r in w.log_records() if r.get("msg") == "job selesai")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def bus(stack: Stack) -> AsyncIterator[Bus]:
    nc = await nats.connect(stack.nats_url)
    b = Bus(js=nc.jetstream())

    async def on_completed(msg) -> None:
        b.completed.append(json.loads(msg.data))

    await nc.subscribe("jobs.ai.completed", cb=on_completed)
    yield b
    await nc.drain()


async def test_slot_pool_bounds_backend_concurrency_across_instances(stack: Stack, bus: Bus) -> None:
    a = start(stack, "slot-a")
    assert await a.wait_ready(), a.log
    b = start(stack, "slot-b")
    assert await b.wait_ready(), b.log
    stack.llama_reset_max()

    prompts = [f"SLOW:0.3:slot-{i}" for i in range(10)]
    for i, p in enumerate(prompts):
        await bus.publish(f"slot-{i}", p)
    assert await wait_for(lambda: done_by(a) + done_by(b) >= 10, 60), a.log + b.log

    stats = stack.llama_stats()
    assert stats["max_active"] == 1  # 2 instance × WORKER_CONCURRENCY=2, backend 1 slot
    assert all(stats["calls"].get(p) == 1 for p in prompts)
    assert json.loads(await bus.kv("AI_LLM_SLOTS", f"{BACKEND}.cap"))["capacity"] == 1  # dari GET /slots
    await stop_all(a, b)


async def test_slot_pool_idle_instance_does_not_starve_busy_one(stack: Stack, bus: Bus) -> None:
    busy = start(stack, "slot-busy")
    assert await busy.wait_ready(), busy.log

    async def run_batch(tag: str) -> float:
        before = done_by(busy)
        t0 = time.monotonic()
        for i in range(5):
            await bus.publish(f"fair-{tag}-{i}", f"SLOW:0.3:fair-{tag}-{i}")
        assert await wait_for(lambda: done_by(busy) - before >= 5, 60, interval=0.05), busy.log
        return time.monotonic() - t0

    alone = await run_batch("alone")
    # Instance lain berbagi backend yang sama tapi antreannya kosong (durable & subject berbeda).
    idle = start(stack, "slot-idle", NATS_SUBJECT="jobs.ai.idle", NATS_DURABLE="slot-idle")
    assert await idle.wait_ready(), idle.log
    await asyncio.sleep(2)
    contended = await run_batch("contended")
    assert contended < max(2 * alone, alone + 1.5), (alone, contended)
    await stop_all(busy, idle)


async def test_slot_pool_busy_instances_share_backend_by_handoff(stack: Stack, bus: Bus) -> None:
    """Dua instance sama-sibuk (polling 1 dtk seperti produksi): yang baru selesai tidak memonopoli slot."""
    slow_poll = dict(SLOT_POLL_INTERVAL="1", WORKER_CONCURRENCY="1", LLM_MAX_CONCURRENCY="1")
    a = start(stack, "hand-a", **slow_poll)
    assert await a.wait_ready(), a.log
    b = start(stack, "hand-b", **slow_poll)
    assert await b.wait_ready(), b.log
    for i in range(8):
        await bus.publish(f"hand-{i}", f"SLOW:0.5:hand-{i}")
    assert await wait_for(lambda: done_by(a) + done_by(b) >= 8, 90), a.log + b.log
    assert done_by(a) >= 2 and done_by(b) >= 2, (done_by(a), done_by(b))
    await stop_all(a, b)


async def test_slot_pool_sigkill_holder_slot_recovers(stack: Stack, bus: Bus) -> None:
    lease = dict(NATS_ACK_WAIT="5", JOB_LEASE_SECONDS="3", SLOT_LEASE_SECONDS="3", WORKER_CONCURRENCY="1",
                 LLM_MAX_CONCURRENCY="1", JOB_TIMEOUT="60")
    c = start(stack, "slot-c", **lease)
    assert await c.wait_ready(), c.log
    await bus.publish("slot-kill", "SLOW:4:slot-kill")
    assert await wait_for(lambda: stack.llama_calls("SLOW:4:slot-kill") == 1, 10), c.log
    holder = json.loads(await bus.kv("AI_LLM_SLOTS", f"{BACKEND}.0"))
    assert holder["holder"] == "slot-c" and holder["job_id"] in (None, "slot-kill")
    c.kill()  # slot & job tertinggal dengan lease aktif

    d = start(stack, "slot-d", **lease)
    assert await d.wait_ready(), d.log
    assert await wait_for(lambda: bus.completed_for("slot-kill"), 30), d.log
    assert bus.completed_for("slot-kill")[0]["worker_id"] == "slot-d"
    await stop_all(d)
    assert await bus.kv("AI_LLM_SLOTS", f"{BACKEND}.0") == b"{}"  # tidak ada slot bocor setelah selesai


async def test_slot_pool_partition_split_brain_is_bounded_and_fenced(stack: Stack, bus: Bus) -> None:
    lease = dict(NATS_ACK_WAIT="5", JOB_LEASE_SECONDS="3", SLOT_LEASE_SECONDS="3", WORKER_CONCURRENCY="1",
                 LLM_MAX_CONCURRENCY="1", JOB_TIMEOUT="60", NATS_PUBLISH_TIMEOUT="2", SLOT_IDLE_BACKOFF="0.3")
    proxy = TcpProxy(stack.nats_port)
    await proxy.start()
    try:
        a = start(stack, "part-a", NATS_URL=f"nats://127.0.0.1:{proxy.port}", **lease)
        assert await a.wait_ready(), a.log
        stack.llama_reset_max()
        await bus.publish("part-1", "SLOW:8:part-1")
        assert await wait_for(lambda: stack.llama_calls("SLOW:8:part-1") == 1, 10), a.log
        b = start(stack, "part-b", **lease)
        assert await b.wait_ready(), b.log

        proxy.partition()  # A tetap "terhubung" tapi tidak bisa memperpanjang slot / lease job
        assert await wait_for(lambda: stack.llama_calls("SLOW:8:part-1") == 2, 20), b.log  # B ambil alih
        proxy.heal()

        assert await wait_for(lambda: "kepemilikan job hilang" in a.log, 20), a.log
        assert await wait_for(lambda: "slot backend diambil alih" in a.log, 10), a.log
        assert await wait_for(lambda: bus.completed_for("part-1"), 30), b.log
        state = json.loads(await bus.kv("AI_JOB_STATE", "part-1"))
        assert state["status"] == "completed" and state["worker_id"] == "part-b"  # commit A ditolak pagar
        assert all(c["worker_id"] == "part-b" for c in bus.completed_for("part-1"))
        assert stack.llama_stats()["max_active"] <= 2  # split-brain: kapasitas + 1
        await stop_all(a, b)
        assert await bus.kv("AI_LLM_SLOTS", f"{BACKEND}.0") == b"{}"
    finally:
        await proxy.stop()
