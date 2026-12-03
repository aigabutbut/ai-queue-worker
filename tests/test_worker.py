import asyncio

import pytest

from ai_worker.worker import Worker, subject_matches
from conftest import make_settings


@pytest.mark.parametrize("pattern,subject,expected", [
    ("jobs.ai.>", "jobs.ai.process", True),
    ("jobs.ai.>", "jobs.ai", False),
    ("jobs.*.process", "jobs.ai.process", True),
    ("jobs.*", "jobs.ai.process", False),
    ("jobs.ai.process", "jobs.ai.process", True),
    ("jobs.ai.completed", "jobs.ai.process", False),
])
def test_subject_matches(pattern, subject, expected):
    assert subject_matches(pattern, subject) is expected


class FakeSub:
    def __init__(self, n_msgs):
        self.remaining = n_msgs
        self.batches = []

    async def fetch(self, batch, timeout):
        self.batches.append(batch)
        if self.remaining <= 0:
            await asyncio.sleep(timeout)
            raise TimeoutError
        take = min(batch, self.remaining)
        self.remaining -= take
        return [object()] * take


class SlowProcessor:
    def __init__(self):
        self.active = 0
        self.max_active = 0
        self.done = 0

    async def handle(self, msg):
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        await asyncio.sleep(0.05)
        self.active -= 1
        self.done += 1


async def test_fetch_never_exceeds_free_slots(tmp_path):
    s = make_settings(worker_concurrency=3, nats_fetch_timeout=0.05, alive_file=str(tmp_path / "alive"))
    w = Worker(s)
    w._sub = FakeSub(10)
    w.processor = SlowProcessor()
    loop_task = asyncio.create_task(w._consume_loop())
    for _ in range(100):
        await asyncio.sleep(0.02)
        if w.processor.done == 10:
            break
    w.stop_event.set()
    await loop_task
    assert w.processor.done == 10
    assert w.processor.max_active <= 3
    assert all(1 <= b <= 3 for b in w._sub.batches)
    assert (tmp_path / "alive").exists()
    await w.llm.aclose()
    await w.alerter.aclose()


async def test_shutdown_waits_then_cancels(tmp_path):
    s = make_settings(shutdown_timeout=0.1)
    w = Worker(s)
    finished, cancelled = [], []

    async def quick():
        await asyncio.sleep(0.01)
        finished.append(1)

    async def stuck():
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.append(1)
            raise

    for coro in (quick(), stuck()):
        t = asyncio.create_task(coro)
        w._inflight.add(t)
        t.add_done_callback(w._inflight.discard)
    await w._shutdown()
    assert finished == [1] and cancelled == [1]


async def test_connect_gives_up_after_timeout():
    from ai_worker.errors import StartupError

    w = Worker(make_settings(nats_url="nats://127.0.0.1:1", nats_connect_timeout=0.5))
    with pytest.raises(StartupError, match="tidak bisa konek"):
        await w._connect()
    await w._shutdown()


async def test_connect_aborts_on_stop_signal():
    from ai_worker.errors import StartupError

    w = Worker(make_settings(nats_url="nats://127.0.0.1:1", nats_connect_timeout=30))
    asyncio.get_running_loop().call_later(0.2, w.stop_event.set)
    with pytest.raises(StartupError, match="shutdown diminta"):
        await asyncio.wait_for(w._connect(), 5)
    await w._shutdown()


async def test_fetch_paused_while_llm_down(tmp_path):
    s = make_settings(worker_concurrency=2, nats_fetch_timeout=0.05, alive_file=str(tmp_path / "alive"))
    w = Worker(s)
    w._sub = FakeSub(2)
    w.processor = SlowProcessor()
    w.gate.mark_down("tes")
    loop_task = asyncio.create_task(w._consume_loop())
    await asyncio.sleep(0.5)
    assert w._sub.batches == []  # tidak ada fetch saat llama.cpp turun
    assert (tmp_path / "alive").exists()  # healthcheck container tetap hidup
    w.gate.mark_up()
    for _ in range(50):
        await asyncio.sleep(0.02)
        if w.processor.done == 2:
            break
    w.stop_event.set()
    await loop_task
    assert w.processor.done == 2
    await w.llm.aclose()
    await w.alerter.aclose()
