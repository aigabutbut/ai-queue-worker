"""Langkah 13.5: kuota harian panggilan cloud (reservasi CAS di KV AI_CLOUD_QUOTA)."""

import asyncio
import json

import pytest
from aiohttp.test_utils import TestClient, TestServer
from nats.js.errors import BucketNotFoundError, KeyWrongLastSequenceError

from ai_worker.config import Settings
from ai_worker.errors import TransientLLMError
from ai_worker.gateway import Gateway
from ai_worker.models import JobStatus
from ai_worker.quota import CloudQuotaStore, QuotaUnavailableError
from ai_worker.state import JobStateStore
from conftest import FakeJS, FakeKV, FakeMsg, job, make_settings, ok_response

# 2026-12-09 12:00 WIB = 05:00 UTC; tengah malam WIB berikutnya = 2026-12-09 17:00 UTC.
NOON_WIB = 1796792400.0
MIDNIGHT_WIB = 1796835600.0
CLOUD = {"subject": "jobs.ai.cloud.analysis", "backend_id": "9router", "provider": "cloud", "data_class": "normal"}
SUBJECT = "jobs.ai.cloud.analysis"


def table(per_day: int | None) -> dict:
    cloud = {**CLOUD, **({"cloud_quota": {"per_day": per_day}} if per_day is not None else {})}
    return {"general": {"subject": "jobs.ai.process", "backend_id": "vm100-gptoss"}, "cloud-analysis": cloud}


def cloud_settings(tmp_path, per_day: int | None = 2, **kw) -> Settings:
    base = dict(routes_json=json.dumps(table(per_day)), worker_route="cloud-analysis", nats_subject=SUBJECT,
                backend_id="9router", llm_provider="cloud", output_dir=str(tmp_path))
    base.update(kw)
    return make_settings(**base)


def normal_job(job_id: str) -> dict:
    return job(job_id, schema_version=3, kind="cloud-analysis", data_class="normal")


def store(kv=None, at: float = NOON_WIB) -> CloudQuotaStore:
    return CloudQuotaStore(kv if kv is not None else FakeKV(), "Asia/Jakarta", clock=lambda: at)


class BrokenKV(FakeKV):
    async def get(self, key):
        raise TimeoutError("nats: timeout")


# ------------------------------------------------------------------ store
def test_key_uses_quota_timezone():
    assert store(at=NOON_WIB).key("cloud-analysis") == "cloud-analysis.20261209"
    assert store(at=MIDNIGHT_WIB - 1).day() == "20261209"
    assert store(at=MIDNIGHT_WIB).day() == "20261210"


async def test_reserve_counts_until_limit_and_is_idempotent():
    q = store()
    assert await q.reserve("c", "a", 2) and await q.reserve("c", "b", 2)
    assert await q.reserve("c", "a", 2)  # sudah dipesan: True tanpa menambah
    assert not await q.reserve("c", "x", 2)
    assert (await q.usage("c"))["used"] == 2


async def test_new_day_resets():
    kv = FakeKV()
    assert await store(kv).reserve("c", "a", 1)
    assert not await store(kv).reserve("c", "b", 1)
    assert await store(kv, at=MIDNIGHT_WIB).reserve("c", "b", 1)


async def test_mark_consumed_tracks_unconsumed():
    q = store()
    await q.reserve("c", "a", 5)
    await q.reserve("c", "b", 5)
    await q.mark_consumed("c", "a")
    await q.mark_consumed("c", "a")  # idempoten
    await q.mark_consumed("c", "tidak-ada")
    assert await q.usage("c") == {"day": "20261209", "used": 2, "reserved_unconsumed": 1}


class RacyKV(FakeKV):
    """Jeda di antara baca dan tulis supaya reservasi paralel benar-benar bersaing (CAS)."""

    async def get(self, key):
        entry = await super().get(key)
        await asyncio.sleep(0)
        return entry

    async def create(self, key, value):
        await asyncio.sleep(0)
        return await super().create(key, value)

    async def update(self, key, value, last=None):
        await asyncio.sleep(0)
        return await super().update(key, value, last)


async def test_parallel_reservations_never_exceed_limit():
    kv = RacyKV()
    a, b = store(kv), store(kv)  # dua instance worker
    results = await asyncio.gather(*[(a if i % 2 else b).reserve("c", f"job-{i}", 5) for i in range(20)])
    assert sum(results) == 5
    data = json.loads(kv.data["c.20261209"].value)
    assert data["used"] == 5 and len(data["jobs"]) == 5


async def test_kv_error_raises_unavailable():
    with pytest.raises(QuotaUnavailableError):
        await store(BrokenKV()).reserve("c", "a", 1)


async def test_cas_always_losing_gives_up():
    class Loser(FakeKV):
        async def create(self, key, value):
            raise KeyWrongLastSequenceError(description="race")

    with pytest.raises(QuotaUnavailableError, match="CAS"):
        await store(Loser()).reserve("c", "a", 1)


# ------------------------------------------------------------- processor
async def test_worker_reserves_then_dlq_when_exhausted(make_harness, tmp_path):
    s = cloud_settings(tmp_path, per_day=1)
    q = store()
    h = make_harness(ok_response(), ok_response(), settings_obj=s, quota=q)
    first = FakeMsg(normal_job("job-a"), subject=SUBJECT)
    await h.processor.handle(first)
    assert first.final == "ack"
    second = FakeMsg(normal_job("job-b"), subject=SUBJECT)
    await h.processor.handle(second)
    assert second.final == "term" and h.llm.calls == 1
    dlq = h.js.on(s.nats_dlq_subject)
    assert dlq[-1]["reason"] == "cloud_quota_exhausted" and dlq[-1]["job_id"] == "job-b"
    state, _ = await h.store.get("job-b")
    assert state.status == JobStatus.FAILED
    assert await q.usage("cloud-analysis") == {"day": "20261209", "used": 1, "reserved_unconsumed": 0}


async def test_redelivery_does_not_count_again(make_harness, tmp_path):
    s = cloud_settings(tmp_path, per_day=1)
    q = store()
    h = make_harness(TransientLLMError("502 dari 9router"), ok_response(), settings_obj=s, quota=q)
    m1 = FakeMsg(normal_job("job-a"), subject=SUBJECT)
    await h.processor.handle(m1)
    assert m1.final == "nak"
    m2 = FakeMsg(normal_job("job-a"), num_delivered=2, subject=SUBJECT)
    await h.processor.handle(m2)
    assert m2.final == "ack" and h.llm.calls == 2
    assert (await q.usage("cloud-analysis"))["used"] == 1


async def test_route_without_cloud_quota_is_unlimited(make_harness, tmp_path):
    s = cloud_settings(tmp_path, per_day=None)
    kv = FakeKV()
    h = make_harness(*[ok_response()] * 3, settings_obj=s, quota=store(kv))
    for i in range(3):
        m = FakeMsg(normal_job(f"job-{i}"), subject=SUBJECT)
        await h.processor.handle(m)
        assert m.final == "ack"
    assert kv.data == {}


async def test_quota_kv_down_defers_without_calling_cloud(make_harness, tmp_path):
    s = cloud_settings(tmp_path, per_day=5)
    h = make_harness(ok_response(), settings_obj=s, quota=store(BrokenKV()))
    m = FakeMsg(normal_job("job-a"), subject=SUBJECT)
    await h.processor.handle(m)
    assert m.final == "nak" and h.llm.calls == 0
    state, _ = await h.store.get("job-a")
    assert state.status == JobStatus.RETRY_WAIT and state.attempts == 0


async def test_exhausted_quota_releases_local_semaphore(make_harness, tmp_path):
    s = cloud_settings(tmp_path, per_day=1)
    sem = asyncio.Semaphore(1)
    q = store()
    await q.reserve("cloud-analysis", "lain", 1)  # kuota sudah habis
    h = make_harness(settings_obj=s, quota=q, semaphore=sem)
    await h.processor.handle(FakeMsg(normal_job("job-a"), subject=SUBJECT))
    assert not sem.locked()


# ---------------------------------------------------------------- gateway
class QuotaJS(FakeJS):
    def __init__(self, kv):
        super().__init__()
        self.kv = kv

    async def key_value(self, bucket):
        if self.kv is None:
            raise BucketNotFoundError
        return self.kv


@pytest.mark.parametrize("bucket", [True, False])
async def test_gateway_routes_show_remaining_quota(tmp_path, bucket):
    s = make_settings(routes_json=json.dumps(table(3)), output_dir=str(tmp_path))
    kv = FakeKV() if bucket else None
    if kv is not None:
        await CloudQuotaStore(kv, s.quota_tz).reserve("cloud-analysis", "a", 3)
    gw = Gateway(s, JobStateStore(FakeKV()), QuotaJS(kv))
    client = TestClient(TestServer(gw.app()))
    await client.start_server()
    try:
        body = await (await client.get("/v1/routes")).json()
    finally:
        await client.close()
    routes = {r["kind"]: r for r in body["routes"]}
    assert "quota_today" not in routes["general"]
    qt = routes["cloud-analysis"]["quota_today"]
    if bucket:
        assert qt["used"] == 1 and qt["remaining"] == 2 and qt["reserved_unconsumed"] == 1
    else:
        assert qt is None


def test_invalid_quota_tz_rejected():
    with pytest.raises(ValueError, match="QUOTA_TZ"):
        make_settings(quota_tz="Mars/Olympus")
