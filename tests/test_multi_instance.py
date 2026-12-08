"""Langkah 1b: registry instance (AI_WORKERS), consumer yang tidak menyusut, Gatus per instance."""

import json

import pytest
from nats.js.api import AckPolicy, ConsumerConfig

from ai_worker import metrics
from ai_worker.config import Settings
from ai_worker.errors import StartupError
from ai_worker.registry import InstanceRegistry
from ai_worker.worker import merge_consumer_config
from conftest import FakeKV, make_settings


class Clock:
    def __init__(self, now: float = 1_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def registry(kv, *, worker_id="w-1", clock=None, sleep=None, **settings):
    s = make_settings(worker_id=worker_id, registry_interval=15, **settings)
    clock = clock or Clock()

    async def no_sleep(_):
        return None

    return InstanceRegistry(kv, s, clock=clock, sleep=sleep or no_sleep)


def record(kv, key="w-1") -> dict:
    return json.loads(kv.data[key].value)


async def test_new_id_registers_record():
    kv = FakeKV()
    reg = registry(kv)
    await reg.register()
    rec = record(kv)
    assert rec["worker_id"] == "w-1" and rec["durable"] == "ai-queue-worker"
    assert rec["subject"] == "jobs.ai.process" and rec["concurrency"] == 2 and rec["inflight"] == 0
    assert rec["lease_until"] == 1_000_000.0 + 45  # 3 × interval
    assert rec["instance_nonce"] == reg.nonce and rec["backend_id"] is None


async def test_refresh_updates_inflight_and_lease():
    kv, clock = FakeKV(), Clock()
    reg = registry(kv, clock=clock)
    await reg.register()
    clock.now += 15
    await reg.refresh(inflight=2)
    rec = record(kv)
    assert rec["inflight"] == 2 and rec["lease_until"] == clock.now + 45


async def test_expired_record_is_taken_over_immediately():
    kv, clock = FakeKV(), Clock()
    old = registry(kv, clock=clock)
    await old.register()
    clock.now += 60  # lease 45 s habis tanpa refresh (crash)
    slept: list[float] = []

    async def sleep(s):
        slept.append(s)

    new = registry(kv, clock=clock, sleep=sleep)
    await new.register()
    assert record(kv)["instance_nonce"] == new.nonce and slept == []


async def test_restart_after_crash_with_live_lease_waits_one_period_then_takes_over():
    kv, clock = FakeKV(), Clock()
    crashed = registry(kv, clock=clock)
    await crashed.register()  # lease masih aktif, tapi tidak ada yang memperbarui lagi
    slept: list[float] = []

    async def sleep(s):
        slept.append(s)
        clock.now += s

    new = registry(kv, clock=clock, sleep=sleep)
    await new.register()
    assert slept == [15] and record(kv)["instance_nonce"] == new.nonce


async def test_live_duplicate_id_is_refused():
    kv, clock = FakeKV(), Clock()
    alive = registry(kv, clock=clock)
    await alive.register()

    async def sleep(s):  # instance lain tetap memperbarui selama kita menunggu
        clock.now += s
        await alive.refresh(inflight=1)

    dup = registry(kv, clock=clock, sleep=sleep)
    with pytest.raises(StartupError, match="WORKER_ID"):
        await dup.register()
    assert record(kv)["instance_nonce"] == alive.nonce


async def test_refresh_after_takeover_by_other_instance_stops_quietly():
    kv, clock = FakeKV(), Clock()
    first = registry(kv, clock=clock)
    await first.register()
    clock.now += 60
    second = registry(kv, clock=clock)
    await second.register()
    await first.refresh(inflight=0)  # tidak menimpa catatan instance baru
    assert record(kv)["instance_nonce"] == second.nonce and first.lost


async def test_deregister_deletes_only_own_record():
    kv = FakeKV()
    reg = registry(kv)
    await reg.register()
    await reg.deregister()
    assert "w-1" not in kv.data
    again = registry(kv)
    await again.register()  # key terhapus → bisa dibuat lagi
    assert record(kv)["instance_nonce"] == again.nonce


def _cfg(**kw) -> ConsumerConfig:
    base = dict(durable_name="d", ack_policy=AckPolicy.EXPLICIT, ack_wait=60.0, max_deliver=10,
                max_ack_pending=2, filter_subject="jobs.ai.process")
    base.update(kw)
    return ConsumerConfig(**base)


def test_consumer_ack_pending_only_ratchets_up():
    merged, warnings = merge_consumer_config(_cfg(max_ack_pending=2), _cfg(max_ack_pending=6))
    assert merged.max_ack_pending == 6 and warnings == []
    merged, _ = merge_consumer_config(_cfg(max_ack_pending=8), _cfg(max_ack_pending=6))
    assert merged.max_ack_pending == 8
    merged, warnings = merge_consumer_config(_cfg(), None)
    assert merged.max_ack_pending == 2 and warnings == []


def test_consumer_config_differences_warn_but_update():
    merged, warnings = merge_consumer_config(
        _cfg(), _cfg(filter_subject="jobs.ai.other", ack_wait=30.0, max_deliver=5))
    assert merged.filter_subject == "jobs.ai.process" and merged.ack_wait == 60.0 and merged.max_deliver == 10
    assert {w.split(":")[0] for w in warnings} == {"filter_subject", "ack_wait", "max_deliver"}


def test_gatus_key_template_requires_explicit_worker_id(monkeypatch):
    monkeypatch.delenv("WORKER_ID", raising=False)
    s = make_settings(worker_id="gpu-a", gatus_external_key="vm_ai-{worker_id}")
    assert s.gatus_key == "vm_ai-gpu-a"
    assert make_settings().gatus_key == "vm-docker_ai-queue-worker-jobs"
    with pytest.raises(ValueError, match="WORKER_ID"):
        Settings(_env_file=None, gatus_external_key="vm_ai-{worker_id}")  # WORKER_ID = hostname implisit
    monkeypatch.setenv("WORKER_ID", "from-env")
    assert Settings(_env_file=None, gatus_external_key="k-{worker_id}").gatus_key == "k-from-env"


def test_info_metric_labels():
    metrics.set_info(make_settings(worker_id="w-9"))
    sample = metrics.INFO.labels("w-9", metrics.VERSION, "jobs.ai.process", "ai-queue-worker")._value.get()
    assert sample == 1
