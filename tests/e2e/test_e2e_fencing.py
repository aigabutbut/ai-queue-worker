"""E2E pagar status job (Langkah 1a): worker beku/mati vs worker lain dengan WORKER_ID berbeda.

Stack sendiri (NATS + fake llama) agar tidak berebut pesan dengan worker di `test_e2e.py`.
Jalankan: pytest -m e2e
"""

from __future__ import annotations

import asyncio
import json
import re
import signal
import urllib.request
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import nats
import pytest
import pytest_asyncio
from nats.js import JetStreamContext

from e2e_stack import Stack, WorkerProc, find_nats_server, free_port, wait_for

NATS_BIN = find_nats_server()
LEASE = 3.0  # detik; heartbeat 1.25 s (NATS_ACK_WAIT=5)

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(NATS_BIN is None, reason="nats-server tidak ditemukan (set NATS_SERVER_BIN)"),
]


@dataclass
class Bus:
    js: JetStreamContext
    completed: list[dict] = field(default_factory=list)
    advisories: list[str] = field(default_factory=list)

    async def kv_state(self, job_id: str) -> dict:
        kv = await self.js.key_value("AI_JOB_STATE")
        return json.loads((await kv.get(job_id)).value)

    def completed_for(self, job_id: str) -> list[dict]:
        return [c for c in self.completed if c["job_id"] == job_id]


@pytest.fixture(scope="module")
def stack(tmp_path_factory) -> Stack:
    s = Stack(tmp_path_factory.mktemp("e2e-fencing"), NATS_BIN)  # type: ignore[arg-type]
    s.start()
    yield s
    s.stop()


def start(stack: Stack, name: str) -> tuple[WorkerProc, int]:
    """Worker dengan identitas, port metrics, dan alive file sendiri."""
    port = free_port()
    w = stack.start_worker(name, WORKER_ID=name, METRICS_PORT=str(port), ALIVE_FILE=str(stack.workdir / name),
                           NATS_ACK_WAIT="5", JOB_LEASE_SECONDS=str(LEASE), WORKER_CONCURRENCY="1",
                           LLM_MAX_CONCURRENCY="1", JOB_TIMEOUT="60")
    return w, port


def fenced_total(port: int) -> float:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as r:
        text = r.read().decode()
    return sum(float(v) for v in re.findall(r"^ai_worker_fenced_total\{[^}]*\} (\S+)$", text, re.M))


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def bus(stack: Stack) -> AsyncIterator[Bus]:
    # Stream & consumer dibuat oleh worker pertama; tunggu dulu supaya publish punya tujuan.
    first, _ = start(stack, "fence-boot")
    assert await first.wait_ready(), first.log
    first.terminate()
    assert await first.wait_exit(30) == 0

    nc = await nats.connect(stack.nats_url)
    b = Bus(js=nc.jetstream())

    async def on_completed(msg) -> None:
        b.completed.append(json.loads(msg.data))

    async def on_advisory(msg) -> None:
        b.advisories.append(msg.subject)

    await nc.subscribe("jobs.ai.completed", cb=on_completed)
    await nc.subscribe("$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>", cb=on_advisory)
    yield b
    await nc.drain()


async def test_frozen_worker_cannot_commit_after_takeover(stack: Stack, bus: Bus) -> None:
    a, a_port = start(stack, "fence-a")
    assert await a.wait_ready(), a.log
    await bus.js.publish("jobs.ai.process", json.dumps({"job_id": "e2e-fence", "prompt": "SLOW:6"}).encode())
    assert await wait_for(lambda: stack.llama_calls("SLOW:6") == 1, 10), a.log

    a.proc.send_signal(signal.SIGSTOP)  # beku lebih lama dari lease & ack_wait
    try:
        b, _ = start(stack, "fence-b")
        assert await b.wait_ready(), b.log
        assert await wait_for(lambda: bus.completed_for("e2e-fence"), 30), b.log
        assert stack.llama_calls("SLOW:6") == 2  # B menjalankan inference sendiri
    finally:
        a.proc.send_signal(signal.SIGCONT)

    # A bangun dengan hasil basi: renew / commit-nya ditolak pagar.
    assert await wait_for(lambda: "kepemilikan job hilang" in a.log, 20), a.log
    await asyncio.sleep(2)
    assert len(bus.completed_for("e2e-fence")) == 1  # sink menerima tepat satu hasil
    assert bus.completed_for("e2e-fence")[0]["worker_id"] == "fence-b"
    state = await bus.kv_state("e2e-fence")
    assert state["status"] == "completed" and state["worker_id"] == "fence-b"
    assert fenced_total(a_port) == 1

    for w in (a, b):
        w.terminate()
        assert await w.wait_exit(30) == 0


async def test_killed_worker_job_taken_over_by_other_id(stack: Stack, bus: Bus) -> None:
    c, _ = start(stack, "fence-c")
    assert await c.wait_ready(), c.log
    await bus.js.publish("jobs.ai.process", json.dumps({"job_id": "e2e-kill", "prompt": "SLOW:4"}).encode())
    assert await wait_for(lambda: stack.llama_calls("SLOW:4") == 1, 10), c.log
    c.kill()

    d, _ = start(stack, "fence-d")
    assert await d.wait_ready(), d.log
    # Redelivery setelah ack_wait (5 s), lease C habis ≤ 3 s, inference 4 s.
    assert await wait_for(lambda: bus.completed_for("e2e-kill"), 25), d.log
    state = await bus.kv_state("e2e-kill")
    assert state["status"] == "completed" and state["worker_id"] == "fence-d" and state["attempts"] == 2
    assert bus.advisories == []  # tidak ada pesan yang habis max_deliver (bug job hilang v1)

    d.terminate()
    assert await d.wait_exit(30) == 0
