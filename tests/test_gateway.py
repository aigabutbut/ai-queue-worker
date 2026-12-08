import asyncio
import json

import pytest
from aiohttp.test_utils import TestClient, TestServer

from ai_worker.gateway import Gateway
from ai_worker.models import JobResult, JobState, JobStatus
from ai_worker.state import JobStateStore
from conftest import FakeJS, FakeKV, make_settings

AUTH = {"Authorization": "Bearer secret"}


@pytest.fixture
async def gw():
    s = make_settings(gateway_api_key="secret", gateway_max_wait=5)
    kv, js = FakeKV(), FakeJS()
    store = JobStateStore(kv)
    client = TestClient(TestServer(Gateway(s, store, js).app()))
    await client.start_server()
    yield client, store, js
    await client.close()


def complete(store, job_id, output="hasil"):
    result = JobResult(job_id=job_id, output=output, attempt=1, llm_attempts=1, duration_ms=1, worker_id="w")
    return store.put(job_id, JobState(status=JobStatus.COMPLETED, worker_id="w", attempts=1,
                                      result=result, result_stored=True))


async def test_auth_required(gw):
    client, _, _ = gw
    assert (await client.post("/v1/jobs", json={"prompt": "x"})).status == 401
    wrong = {"Authorization": "Bearer salah"}
    assert (await client.post("/v1/jobs", json={"prompt": "x"}, headers=wrong)).status == 401
    assert (await client.get("/healthz")).status == 200  # healthz tanpa auth


async def test_submit_generates_id_marks_queued_and_publishes(gw):
    client, _, js = gw
    resp = await client.post("/v1/jobs", json={"prompt": "halo", "metadata": {"agent": "n8n"}},
                             headers={"X-API-Key": "secret"})
    body = await resp.json()
    assert resp.status == 202 and body["status"] == "queued"
    job_id = body["job_id"]
    assert len(job_id) == 32
    subject, payload, headers = js.published[0]
    assert subject == "jobs.ai.process" and headers == {"Nats-Msg-Id": f"job-{job_id}"}
    assert json.loads(payload)["job_id"] == job_id and json.loads(payload)["metadata"] == {"agent": "n8n"}


async def test_invalid_job_400(gw):
    client, _, js = gw
    resp = await client.post("/v1/jobs", json={"job_id": "a", "prompt": "x", "params": {"grammar": "?"}},
                             headers=AUTH)
    assert resp.status == 400 and "grammar" in (await resp.json())["error"]
    assert (await client.post("/v1/jobs", data=b"{bad", headers=AUTH)).status == 400
    assert not js.published


async def test_wait_returns_result_when_worker_completes(gw):
    client, store, _ = gw

    async def fake_worker():
        await asyncio.sleep(0.7)
        await complete(store, "job-w", "jawaban")

    task = asyncio.create_task(fake_worker())
    resp = await client.post("/v1/jobs?wait=5", json={"job_id": "job-w", "prompt": "x"}, headers=AUTH)
    await task
    body = await resp.json()
    assert resp.status == 200 and body["status"] == "completed" and body["result"]["output"] == "jawaban"


async def test_completed_job_returns_cached_result_without_publish(gw):
    client, store, js = gw
    await complete(store, "job-done")
    resp = await client.post("/v1/jobs", json={"job_id": "job-done", "prompt": "x"}, headers=AUTH)
    assert resp.status == 200 and (await resp.json())["result"]["output"] == "hasil"
    assert not js.published


async def test_processing_job_not_republished(gw):
    client, store, js = gw
    await store.put("job-p", JobState(status=JobStatus.PROCESSING, worker_id="w", attempts=1, lease_until=9e9))
    resp = await client.post("/v1/jobs", json={"job_id": "job-p", "prompt": "x"}, headers=AUTH)
    assert resp.status == 202 and (await resp.json())["status"] == "processing"
    assert not js.published


async def test_get_job(gw):
    client, store, _ = gw
    assert (await client.get("/v1/jobs/nope", headers=AUTH)).status == 404
    await store.put("job-f", JobState(status=JobStatus.FAILED, worker_id="w", attempts=3, error="permanent"))
    body = await (await client.get("/v1/jobs/job-f", headers=AUTH)).json()
    assert body["status"] == "failed" and body["error"] == "permanent"
    assert (await client.get("/v1/jobs/job-f?wait=abc", headers=AUTH)).status == 400


class FlakyStore:
    """Membungkus store: melempar TimeoutError (NATS restart) untuk N panggilan pertama."""

    def __init__(self, inner, failures):
        self.inner, self.failures = inner, failures

    async def get(self, job_id):
        if self.failures > 0:
            self.failures -= 1
            raise TimeoutError("nats: timeout")
        return await self.inner.get(job_id)

    async def claim(self, *a):
        return await self.inner.claim(*a)


async def _client(store, js, **kw):
    s = make_settings(gateway_api_key="secret", gateway_max_wait=5, **kw)
    gw = Gateway(s, store, js)
    client = TestClient(TestServer(gw.app()))
    await client.start_server()
    return gw, client


async def test_nats_blip_during_long_poll_recovers():
    inner = JobStateStore(FakeKV())
    await complete(inner, "job-blip", "tetap dapat")
    _gw, client = await _client(FlakyStore(inner, failures=2), FakeJS())
    try:
        resp = await client.get("/v1/jobs/job-blip?wait=5", headers=AUTH)
        assert resp.status == 200 and (await resp.json())["result"]["output"] == "tetap dapat"
    finally:
        await client.close()


async def test_nats_down_returns_503_with_job_id_not_504():
    _gw, client = await _client(FlakyStore(JobStateStore(FakeKV()), failures=10**6), FakeJS())
    try:
        resp = await client.get("/v1/jobs/job-x?wait=1", headers=AUTH)
        body = await resp.json()
        assert resp.status == 503 and body["job_id"] == "job-x" and resp.headers["Retry-After"] == "5"
        resp = await client.post("/v1/jobs", json={"job_id": "job-y", "prompt": "x"}, headers=AUTH)
        assert resp.status == 503 and (await resp.json())["job_id"] == "job-y"
    finally:
        await client.close()


async def test_shutdown_answers_pending_long_poll_with_202():
    store = JobStateStore(FakeKV())
    gw, client = await _client(store, FakeJS())
    try:
        task = asyncio.create_task(client.post("/v1/jobs?wait=5", json={"job_id": "job-s", "prompt": "x"},
                                               headers=AUTH))
        await asyncio.sleep(0.3)
        started = asyncio.get_running_loop().time()
        gw.stopping.set()
        resp = await task
        assert resp.status == 202 and (await resp.json())["status"] == "queued"
        assert asyncio.get_running_loop().time() - started < 1.5
    finally:
        await client.close()


async def test_unknown_status_from_newer_worker_is_returned_raw(gw):
    client, store, _ = gw
    await store._kv.create("job-x", b'{"status": "cancelled", "worker_id": "w", "attempts": 1}')
    resp = await client.get("/v1/jobs/job-x", headers=AUTH)
    body = await resp.json()
    assert resp.status == 202 and body["status"] == "cancelled"  # bukan terminal bagi gateway v1
