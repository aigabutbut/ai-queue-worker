"""E2E multi-instance (Langkah 1b): dua worker satu durable, registry AI_WORKERS, ID ganda ditolak.

Stack sendiri agar tidak berebut pesan dengan worker di modul E2E lain. Jalankan: pytest -m e2e
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator

import nats
import pytest
import pytest_asyncio
from nats.js import JetStreamContext
from nats.js.errors import KeyNotFoundError

from e2e_stack import Stack, WorkerProc, find_nats_server, free_port, wait_for

NATS_BIN = find_nats_server()
JOBS = 20

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(NATS_BIN is None, reason="nats-server tidak ditemukan (set NATS_SERVER_BIN)"),
]


@pytest.fixture(scope="module")
def stack(tmp_path_factory) -> Stack:
    s = Stack(tmp_path_factory.mktemp("e2e-multi"), NATS_BIN)  # type: ignore[arg-type]
    s.start()
    yield s
    s.stop()


def start(stack: Stack, name: str, worker_id: str, **extra: str) -> WorkerProc:
    return stack.start_worker(name, WORKER_ID=worker_id, METRICS_PORT=str(free_port()),
                              ALIVE_FILE=str(stack.workdir / f"{name}.alive"), REGISTRY_INTERVAL="1",
                              WORKER_CONCURRENCY="2", LLM_MAX_CONCURRENCY="2", **extra)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def js(stack: Stack) -> AsyncIterator[JetStreamContext]:
    nc = await nats.connect(stack.nats_url)
    yield nc.jetstream()
    await nc.drain()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def pair(stack: Stack) -> AsyncIterator[tuple[WorkerProc, WorkerProc]]:
    a = start(stack, "multi-a", "multi-a", NATS_MAX_ACK_PENDING="4")  # Σ WORKER_CONCURRENCY
    assert await a.wait_ready(), a.log
    b = start(stack, "multi-b", "multi-b")  # default 2: consumer tidak boleh menyusut
    assert await b.wait_ready(), b.log
    yield a, b
    for w in (a, b):
        w.terminate()
        await w.wait_exit(30)


def done_by(w: WorkerProc) -> int:
    return sum(1 for r in w.log_records() if r.get("msg") == "job selesai")


async def test_two_workers_same_durable_no_duplicate_inference(stack: Stack, js: JetStreamContext,
                                                               pair: tuple[WorkerProc, WorkerProc]) -> None:
    a, b = pair
    prompts = [f"SLOW:0.3:multi-{i}" for i in range(JOBS)]
    for i, p in enumerate(prompts):
        await js.publish("jobs.ai.process", json.dumps({"job_id": f"multi-{i}", "prompt": p}).encode())

    assert await wait_for(lambda: done_by(a) + done_by(b) >= JOBS, 60), a.log + b.log
    calls = stack.llama_stats()["calls"]
    assert all(calls.get(p) == 1 for p in prompts), {p: calls.get(p) for p in prompts}  # 0 duplikat
    assert done_by(a) > 0 and done_by(b) > 0  # pekerjaan benar-benar terbagi

    info = await js.consumer_info("AI_JOBS", "ai-queue-worker")
    assert info.config.max_ack_pending == 4  # tidak menyusut ke 2 saat worker B start

    kv = await js.key_value("AI_WORKERS")
    rec = json.loads((await kv.get("multi-a")).value)
    assert rec["worker_id"] == "multi-a" and rec["durable"] == "ai-queue-worker"


async def test_live_duplicate_worker_id_exits_nonzero(stack: Stack, pair: tuple[WorkerProc, WorkerProc]) -> None:
    dup = start(stack, "multi-a-dup", "multi-a")
    rc = await dup.wait_exit(30)
    assert rc != 0
    assert "WORKER_ID" in dup.log and "dipakai instance lain" in dup.log
    assert pair[0].proc.poll() is None  # instance asli tetap jalan


async def test_clean_shutdown_removes_registry_record(stack: Stack, js: JetStreamContext) -> None:
    w = start(stack, "multi-c", "multi-c")
    assert await w.wait_ready(), w.log
    kv = await js.key_value("AI_WORKERS")
    assert (await kv.get("multi-c")).value
    w.terminate()
    assert await w.wait_exit(30) == 0
    with pytest.raises(KeyNotFoundError):  # KeyDeletedError turunan KeyNotFoundError
        await kv.get("multi-c")
