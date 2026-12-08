"""Langkah 2: slot pool terdistribusi (AI_LLM_SLOTS)."""

import asyncio
import json
import random

import httpx
import pytest
from nats.js.errors import KeyWrongLastSequenceError

from ai_worker import metrics
from ai_worker.config import Settings
from ai_worker.errors import PermanentJobError, TransientLLMError
from ai_worker.gate import LLMGate
from ai_worker.heartbeat import Heartbeat
from ai_worker.llm_client import LlamaClient
from ai_worker.slots import SlotPool
from ai_worker.worker import Worker
from conftest import FakeKV, FakeMsg, job, make_settings, ok_response


class Clock:
    def __init__(self, now: float = 1_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def pool(kv, *, worker_id="w-1", clock=None, sleep=None, **settings) -> SlotPool:
    s = make_settings(worker_id=worker_id, slot_pool_enabled=True, backend_id="gpu-a",
                      slot_poll_interval=0.01, **settings)

    async def no_sleep(_):
        return None

    return SlotPool(kv, s, clock=clock or Clock(), sleep=sleep or no_sleep, rng=random.Random(0))


def value(kv, key) -> dict:
    return json.loads(kv.data[key].value)


def lost_total() -> float:
    return metrics.SLOT_LOST._value.get()


# ------------------------------------------------------------------- config
def test_slot_mode_requires_backend_id():
    with pytest.raises(ValueError, match="BACKEND_ID"):
        make_settings(slot_pool_enabled=True)
    with pytest.raises(ValueError):
        make_settings(slot_pool_enabled=True, backend_id="GPU.A")  # titik & huruf besar ditolak
    s = make_settings(slot_pool_enabled=True, backend_id="vm100-gptoss", worker_concurrency=3,
                      llm_max_concurrency=2)
    assert s.slots_per_instance == 2 and s.slot_lease == 30
    assert Settings(_env_file=None).slot_pool_enabled is False  # default = perilaku v1


# ---------------------------------------------------------------- kapasitas
async def test_capacity_from_config_wins_over_discovery():
    kv = FakeKV()
    assert await pool(kv, llm_backend_slots=2).init_capacity(discovered=4) == 2
    assert value(kv, "gpu-a.cap")["capacity"] == 2


async def test_capacity_discovered_then_default_one():
    kv = FakeKV()
    assert await pool(kv).init_capacity(discovered=3) == 3
    assert await pool(FakeKV()).init_capacity(discovered=None) == 1


async def test_second_instance_reads_shared_capacity():
    kv = FakeKV()
    await pool(kv, llm_backend_slots=2).init_capacity(None)
    assert await pool(kv, worker_id="w-2").init_capacity(discovered=5) == 2  # tanpa config: ikut key .cap


async def test_instance_with_different_config_updates_capacity():
    kv = FakeKV()
    first = pool(kv, llm_backend_slots=1)
    await first.init_capacity(None)
    await pool(kv, worker_id="w-2", llm_backend_slots=3).init_capacity(None)
    assert value(kv, "gpu-a.cap")["capacity"] == 3
    assert await first.refresh_capacity() == 3  # instance lain ikut membaca ulang


# ------------------------------------------------------- acquire / release
async def test_acquire_writes_record_and_release_empties_with_cas():
    kv, clock = FakeKV(), Clock()
    p = pool(kv, clock=clock)
    await p.init_capacity(None)
    slot = await p.acquire()
    rec = value(kv, "gpu-a.0")
    assert rec["holder"] == "w-1" and rec["nonce"] == p.nonce and rec["lease_until"] == clock.now + 30
    assert p.held == 1
    await p.release(slot)
    assert kv.data["gpu-a.0"].value == b"{}" and p.held == 0
    await p.release(slot)  # idempoten
    assert p.held == 0


async def test_full_pool_waits_until_released():
    kv = FakeKV()
    a, b = pool(kv), pool(kv, worker_id="w-2")
    await a.init_capacity(None)
    held = await a.acquire()
    assert await b.acquire(timeout=0) is None  # penuh

    async def sleep_then_free(_):
        await a.release(held)

    b._sleep = sleep_then_free
    slot = await b.acquire()
    assert slot.key == "gpu-a.0" and value(kv, "gpu-a.0")["holder"] == "w-2"


async def test_capacity_bounds_concurrent_holders():
    kv = FakeKV()
    pools = [pool(kv, worker_id=f"w-{i}", llm_backend_slots=2) for i in range(3)]
    await pools[0].init_capacity(None)
    got = [await p.acquire(timeout=0) for p in pools]
    assert sum(s is not None for s in got) == 2


async def test_expired_slot_is_taken_over():
    kv, clock = FakeKV(), Clock()
    crashed = pool(kv, clock=clock)
    await crashed.init_capacity(None)
    await crashed.acquire()
    clock.now += 31  # lease habis tanpa renew
    slot = await pool(kv, worker_id="w-2", clock=clock).acquire(timeout=0)
    assert slot is not None and value(kv, "gpu-a.0")["holder"] == "w-2"


async def test_cas_race_lost_tries_next_slot():
    class RacyKV(FakeKV):
        raced = False

        async def create(self, key, value):
            if key.endswith((".0", ".1")) and not self.raced:
                self.raced = True  # instance lain menang tepat di slot pertama yang dicoba
                await super().create(key, b'{"holder":"other","lease_until":9e12}')
                raise KeyWrongLastSequenceError(description="race")
            return await super().create(key, value)

    kv = RacyKV()
    p = pool(kv, llm_backend_slots=2)
    await p.init_capacity(None)
    slot = await p.acquire(timeout=1)
    assert slot is not None and value(kv, slot.key)["holder"] == "w-1"
    others = [k for k in ("gpu-a.0", "gpu-a.1") if k != slot.key]
    assert value(kv, others[0])["holder"] == "other"


async def test_renew_extends_lease_and_records_job_id():
    kv, clock = FakeKV(), Clock()
    p = pool(kv, clock=clock)
    await p.init_capacity(None)
    slot = await p.acquire()
    slot.job_id = "job-9"
    clock.now += 10
    await p.renew(slot)
    rec = value(kv, "gpu-a.0")
    assert rec["lease_until"] == clock.now + 30 and rec["job_id"] == "job-9"


async def test_lost_slot_is_never_written_again():
    kv, clock = FakeKV(), Clock()
    a = pool(kv, clock=clock)
    await a.init_capacity(None)
    slot = await a.acquire()
    clock.now += 31  # A terputus melewati lease
    b_slot = await pool(kv, worker_id="w-2", clock=clock).acquire(timeout=0)
    before = lost_total()
    await a.renew(slot)  # A tersambung lagi: CAS gagal → hilang
    assert slot.lost and lost_total() == before + 1
    await a.release(slot)  # tidak boleh membebaskan slot milik w-2
    assert value(kv, b_slot.key)["holder"] == "w-2" and a.held == 0


# ------------------------------------------------------- handoff fairness
async def test_waiting_instance_wins_slot_after_release():
    """Holder yang baru melepas slot tidak boleh langsung merebutnya lagi saat instance lain menunggu."""
    kv, clock = FakeKV(), Clock()
    a, b = pool(kv, clock=clock), pool(kv, worker_id="w-2", clock=clock)
    await a.init_capacity(None)
    held = await a.acquire()
    rounds = []

    async def b_sleep(_):
        if not rounds:
            assert value(kv, "gpu-a.want")["by"] == "w-2"  # b mencatat diri sebagai penunggu
            await a.release(held)
            rounds.append(await a.acquire(timeout=0))  # a mencoba lagi seketika: harus mengalah
        clock.now += 1

    b._sleep = b_sleep
    slot = await b.acquire()
    assert rounds == [None]
    assert value(kv, slot.key)["holder"] == "w-2"
    assert kv.data["gpu-a.want"].value == b"{}"  # petunjuk dikosongkan setelah penunggu dapat slot


async def test_own_or_expired_want_does_not_block():
    kv, clock = FakeKV(), Clock()
    a, b = pool(kv, clock=clock), pool(kv, worker_id="w-2", clock=clock)
    await a.init_capacity(None)
    assert await a._announce_want()
    assert await a.acquire(timeout=0) is not None  # petunjuk milik sendiri tidak menghalangi
    await b._announce_want()
    clock.now += b.want_ttl + 1  # penunggu mati: petunjuk kedaluwarsa
    assert not await pool(kv, worker_id="w-3", clock=clock).others_waiting()


async def test_want_not_overwritten_and_not_written_without_work():
    kv, clock = FakeKV(), Clock()
    a, b = pool(kv, clock=clock), pool(kv, worker_id="w-2", clock=clock)
    await a.init_capacity(None)
    await a.acquire()
    idle = pool(kv, worker_id="w-idle", clock=clock)

    async def no_work():
        return False

    async def stop_after_one(_):
        raise asyncio.CancelledError

    idle._sleep = stop_after_one
    with pytest.raises(asyncio.CancelledError):
        await idle.acquire(has_work=no_work)
    assert "gpu-a.want" not in kv.data  # antrean kosong: tidak merebut giliran
    assert await b._announce_want()
    assert not await pool(kv, worker_id="w-3", clock=clock)._announce_want()  # antre di belakang w-2
    assert value(kv, "gpu-a.want")["by"] == "w-2"


# ------------------------------------------------------------------ heartbeat
async def test_heartbeat_runs_extra_beats():
    calls = []

    async def on_beat():
        calls.append("job")

    async def extra():
        calls.append("slot")

    msg = FakeMsg(job())
    async with Heartbeat(msg, 0.01, on_beat=on_beat, extra_beats=[extra]):
        await asyncio.sleep(0.05)
    assert calls[:2] == ["job", "slot"] and msg.in_progress_count >= 1


# ------------------------------------------------------------------ processor
def slot_harness(make_harness, *behaviours, **settings):
    s = make_settings(slot_pool_enabled=True, backend_id="gpu-a", **settings)
    kv = FakeKV()
    p = SlotPool(kv, s)
    h = make_harness(*behaviours, settings_obj=s, slot_pool=p,
                     semaphore=asyncio.Semaphore(0))  # mode slot tidak boleh menunggu semaphore lokal
    return h, p, kv


async def held_slot(p):
    await p.init_capacity(None)
    return await p.acquire()


async def hang():
    await asyncio.sleep(60)


@pytest.mark.parametrize("behaviour,expected", [
    (ok_response(), "ack"),
    (TransientLLMError("500"), "nak"),
    (PermanentJobError("400"), "term"),
], ids=["ack", "nak", "dlq"])
async def test_slot_released_on_every_exit(make_harness, tmp_path, behaviour, expected):
    h, p, kv = slot_harness(make_harness, behaviour, output_dir=str(tmp_path))
    slot = await held_slot(p)
    msg = FakeMsg(job())
    await h.processor.handle(msg, slot)
    assert msg.final == expected
    assert kv.data["gpu-a.0"].value == b"{}" and p.held == 0


async def test_slot_released_on_job_timeout(make_harness, tmp_path):
    async def slow():
        await asyncio.sleep(5)

    h, p, kv = slot_harness(make_harness, slow, output_dir=str(tmp_path), job_timeout=0.05)
    msg = FakeMsg(job())
    await h.processor.handle(msg, await held_slot(p))
    assert msg.final == "nak" and kv.data["gpu-a.0"].value == b"{}"


async def test_slot_released_on_llm_queue_timeout(make_harness, tmp_path):
    h, p, kv = slot_harness(make_harness, output_dir=str(tmp_path), llm_queue_timeout=0.05)
    h.processor.gate = LLMGate()
    h.processor.gate.mark_down("tes")
    msg = FakeMsg(job())
    await h.processor.handle(msg, await held_slot(p))
    assert msg.final == "nak" and h.llm.calls == 0 and kv.data["gpu-a.0"].value == b"{}"
    h.processor.gate.mark_up()


async def test_slot_released_on_cancel(make_harness, tmp_path):
    h, p, kv = slot_harness(make_harness, hang, output_dir=str(tmp_path))
    msg = FakeMsg(job())
    task = asyncio.create_task(h.processor.handle(msg, await held_slot(p)))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert kv.data["gpu-a.0"].value == b"{}" and p.held == 0


# ---------------------------------------------------------------- worker lane
class EmptySub:
    def __init__(self, worker):
        self.worker = worker
        self.fetches = []

    async def fetch(self, batch, timeout):
        self.fetches.append((batch, timeout))
        self.worker.stop_event.set()
        raise TimeoutError


async def test_lane_releases_slot_when_queue_empty(tmp_path):
    s = make_settings(slot_pool_enabled=True, backend_id="gpu-a", slot_idle_backoff=0,
                      alive_file=str(tmp_path / "alive"))
    w = Worker(s)
    kv = FakeKV()
    w.slot_pool = SlotPool(kv, s)
    await w.slot_pool.init_capacity(None)
    w.processor = object()  # tidak boleh dipanggil
    w._sub = EmptySub(w)
    await asyncio.wait_for(w._slot_lane(), 5)
    assert w._sub.fetches == [(1, s.slot_fetch_timeout)]
    assert kv.data["gpu-a.0"].value == b"{}" and w.slot_pool.held == 0
    await w.llm.aclose()
    await w.alerter.aclose()


# ---------------------------------------------------------------- discovery
@pytest.mark.parametrize("status,body,expected", [
    (200, [{"id": 0}, {"id": 1}, {"id": 2}, {"id": 3}], 4),
    (404, {"error": "not found"}, None),
    (501, {"error": "slots disabled"}, None),
    (200, {"router": True}, None),
])
async def test_discover_slots(status, body, expected):
    def handler(request):
        assert request.url.path == "/slots"
        return httpx.Response(status, json=body)

    client = httpx.AsyncClient(base_url="http://llm", transport=httpx.MockTransport(handler))
    llm = LlamaClient(make_settings(), client=client)
    assert await llm.discover_slots() == expected
    await llm.aclose()
