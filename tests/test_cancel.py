"""Langkah 8b-1: cancel job (ADR 0001 §5). KV = sumber kebenaran; `ai.control.cancel` hanya sinyal cepat."""

import asyncio
import json
import time

import pytest
from aiohttp.test_utils import TestClient, TestServer

from ai_worker.cancel import request_cancel
from ai_worker.gateway import Gateway
from ai_worker.models import CancelRequest, JobResult, JobState, JobStatus
from ai_worker.state import JobStateStore
from conftest import FakeJS, FakeKV, FakeMsg, job, make_settings, ok_response

AUTH = {"Authorization": "Bearer secret"}


async def state_of(store, job_id="job-1") -> JobState:
    st, _ = await store.get(job_id)
    return st


def events(js) -> list[str]:
    return [json.loads(p)["status"] for s, p, _ in js.published if s.startswith("ai.events.job.")]


# ------------------------------------------------------------------ request_cancel (dipakai gateway & service V4)
async def test_cancel_unknown_job_writes_tombstone():
    store = JobStateStore(FakeKV())
    out = await request_cancel(store, "job-x", reason="tidak jadi", by="n8n")
    assert out.outcome == "cancelled" and out.signal is False
    st = await state_of(store, "job-x")
    assert st.status == JobStatus.CANCELLED and st.cancel_requested.by == "n8n"


@pytest.mark.parametrize("status", [JobStatus.QUEUED, JobStatus.RETRY_WAIT])
async def test_cancel_waiting_job_is_immediate(status):
    store = JobStateStore(FakeKV())
    await store.put("job-q", JobState(status=status, worker_id="gateway"))
    out = await request_cancel(store, "job-q", reason="r", by="c")
    assert out.outcome == "cancelled" and (await state_of(store, "job-q")).status == JobStatus.CANCELLED


async def test_cancel_processing_marks_request_and_needs_signal():
    store = JobStateStore(FakeKV())
    await store.put("job-p", JobState(status=JobStatus.PROCESSING, worker_id="w", attempts=1,
                                      lease_until=time.time() + 60))
    out = await request_cancel(store, "job-p", reason="r", by="c")
    assert out.outcome == "cancelling" and out.signal is True
    st = await state_of(store, "job-p")
    assert st.status == JobStatus.PROCESSING and st.worker_id == "w" and st.cancel_requested.reason == "r"
    again = await request_cancel(store, "job-p", reason="r2", by="c")
    assert again.outcome == "cancelling" and (await state_of(store, "job-p")).cancel_requested.reason == "r"


async def test_cancel_processing_with_dead_owner_is_immediate():
    store = JobStateStore(FakeKV())
    await store.put("job-d", JobState(status=JobStatus.PROCESSING, worker_id="w", attempts=1,
                                      lease_until=time.time() - 5))
    out = await request_cancel(store, "job-d", reason="r", by="c")
    assert out.outcome == "cancelled" and (await state_of(store, "job-d")).status == JobStatus.CANCELLED


@pytest.mark.parametrize("status", [JobStatus.COMPLETED, JobStatus.FAILED, "status-masa-depan"])
async def test_cancel_finished_or_unknown_is_noop(status):
    store = JobStateStore(FakeKV())
    await store.put("job-c", JobState(status=status, worker_id="w", attempts=1))
    out = await request_cancel(store, "job-c", reason="r", by="c")
    assert out.outcome == "conflict" and str((await state_of(store, "job-c")).status) == str(status)


async def test_cancel_loses_race_to_completion():
    """Worker menulis COMPLETED tepat sebelum CAS pembatal → pembatal membaca ulang lalu no-op (409)."""
    kv = FakeKV()
    store = JobStateStore(kv)
    await store.put("job-r", JobState(status=JobStatus.PROCESSING, worker_id="w", attempts=1,
                                      lease_until=time.time() + 60))

    class RacingStore(JobStateStore):
        raced = False

        async def update(self, job_id, state, last):
            if not self.raced:
                self.raced = True
                await store.put(job_id, JobState(status=JobStatus.COMPLETED, worker_id="w", attempts=1))
            return await super().update(job_id, state, last)

    out = await request_cancel(RacingStore(kv), "job-r", reason="r", by="c")
    assert out.outcome == "conflict" and (await state_of(store, "job-r")).status == JobStatus.COMPLETED


# ------------------------------------------------------------------ worker
async def test_worker_acks_cancelled_job_without_processing(make_harness):
    h = make_harness(ok_response())
    await request_cancel(h.store, "job-1", reason="r", by="c")
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.actions == [("ack", None)] and h.llm.calls == 0
    assert (await state_of(h.store)).status == JobStatus.CANCELLED


async def test_worker_finishes_cancel_of_dead_owner(make_harness):
    h = make_harness(ok_response())
    await h.store.put("job-1", JobState(status=JobStatus.PROCESSING, worker_id="mati", attempts=1,
                                        lease_until=time.time() - 1))
    _, rev = await h.store.get("job-1")
    st = (await state_of(h.store)).model_copy(update={"cancel_requested": CancelRequest(reason="r", by="c")})
    await h.store.update("job-1", st, rev)
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.actions == [("ack", None)] and h.llm.calls == 0
    assert (await state_of(h.store)).status == JobStatus.CANCELLED


def cancel_during_inference(h, *, signal: bool, sleep: float = 5.0):
    async def run():
        await request_cancel(h.store, "job-1", reason="dibatalkan user", by="tes")
        if signal:
            await h.processor.check_cancel("job-1")
        await asyncio.sleep(sleep)
        return ok_response("terlambat")
    return run


async def test_inflight_cancel_by_signal_terms_without_nak_or_dlq(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), events_enabled=True, llm_cancel_verified=True)
    h = make_harness(settings_obj=s)
    h.llm.behaviours = [cancel_during_inference(h, signal=True)]
    msg = FakeMsg(job())
    t0 = time.monotonic()
    await h.processor.handle(msg)
    assert time.monotonic() - t0 < 2, "sinyal harus menghentikan inference segera"
    assert msg.actions == [("term", None)]
    st = await state_of(h.store)
    assert st.status == JobStatus.CANCELLED and st.worker_id == "test-worker" and "dibatalkan user" in st.error
    assert not h.js.on("jobs.ai.dlq") and not h.js.on("jobs.ai.completed")
    assert events(h.js) == ["started", "cancelled"]


async def test_inflight_cancel_without_signal_stops_at_next_renew(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), nats_ack_wait=5, job_timeout=10, llm_cancel_verified=True)
    h = make_harness(settings_obj=s)  # heartbeat tiap 1.25 dtk
    h.llm.behaviours = [cancel_during_inference(h, signal=False, sleep=8)]
    msg = FakeMsg(job())
    t0 = time.monotonic()
    await h.processor.handle(msg)
    assert time.monotonic() - t0 < 4, "renew berikutnya harus menemukan cancel_requested"
    assert msg.actions == [("term", None)] and (await state_of(h.store)).status == JobStatus.CANCELLED


async def test_cancel_landing_before_commit_wins(make_harness, tmp_path):
    """Sinyal & renew tidak sempat: commit COMPLETED kalah CAS, lalu worker menyelesaikan cancel."""
    h = make_harness()
    h.llm.behaviours = [cancel_during_inference(h, signal=False, sleep=0)]
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.actions == [("term", None)]
    assert (await state_of(h.store)).status == JobStatus.CANCELLED
    assert not h.js.on("jobs.ai.completed")


async def test_signal_for_unrequested_job_is_ignored(make_harness):
    """Sinyal tanpa cancel_requested di KV (palsu/basi) tidak menghentikan job."""
    h = make_harness()

    async def run():
        await h.processor.check_cancel("job-1")
        return ok_response("tetap jalan")
    h.llm.behaviours = [run]
    msg = FakeMsg(job())
    await h.processor.handle(msg)
    assert msg.final == "ack" and (await state_of(h.store)).status == JobStatus.COMPLETED


async def test_shutdown_still_naks(make_harness):
    h = make_harness()

    async def slow():
        await asyncio.sleep(10)
    h.llm.behaviours = [slow]
    msg = FakeMsg(job())
    task = asyncio.create_task(h.processor.handle(msg))
    await asyncio.sleep(0.2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert msg.final == "nak" and (await state_of(h.store)).status == JobStatus.RETRY_WAIT


async def test_backend_idle_wait_uses_slots_then_grace(make_harness, tmp_path):
    s = make_settings(output_dir=str(tmp_path), cancel_slot_grace=0.6)
    h = make_harness(settings_obj=s)
    h.llm.processing = [1, 1, 0]
    t0 = time.monotonic()
    await h.processor._wait_backend_idle(poll=0.05)
    assert time.monotonic() - t0 < 0.5 and h.llm.processing == []
    h.llm.processing = None  # /slots tidak terbaca → tunggu grace penuh
    t0 = time.monotonic()
    await h.processor._wait_backend_idle(poll=0.05)
    assert 0.55 < time.monotonic() - t0 < 1.0


# ------------------------------------------------------------------ gateway DELETE
@pytest.fixture
async def cgw():
    s = make_settings(gateway_api_key="secret", gateway_max_wait=5, cancel_enabled=True)
    kv, js = FakeKV(), FakeJS()
    store = JobStateStore(kv)
    client = TestClient(TestServer(Gateway(s, store, js).app()))
    await client.start_server()
    yield client, store, js
    await client.close()


async def test_delete_disabled_by_default():
    s = make_settings(gateway_api_key="secret")
    client = TestClient(TestServer(Gateway(s, JobStateStore(FakeKV()), FakeJS()).app()))
    await client.start_server()
    resp = await client.delete("/v1/jobs/job-1", headers=AUTH)
    assert resp.status == 403 and (await resp.json())["reason"] == "cancel_disabled"
    await client.close()


async def test_delete_queued_then_resubmit_is_not_republished(cgw):
    client, _store, js = cgw
    await client.post("/v1/jobs", json={"job_id": "job-q", "prompt": "x"}, headers=AUTH)
    js.published.clear()
    resp = await client.delete("/v1/jobs/job-q?reason=salah%20kirim", headers=AUTH)
    body = await resp.json()
    assert resp.status == 200 and body["status"] == "cancelled" and body["cancel_requested"]["reason"] == "salah kirim"
    assert body["cancel_requested"]["by"] == "default"
    again = await client.post("/v1/jobs", json={"job_id": "job-q", "prompt": "x"}, headers=AUTH)
    assert again.status == 200 and (await again.json())["status"] == "cancelled" and not js.published


async def test_delete_processing_signals_worker_and_waits(cgw):
    client, store, js = cgw
    await store.put("job-p", JobState(status=JobStatus.PROCESSING, worker_id="w", attempts=1,
                                      lease_until=time.time() + 60))
    resp = await client.delete("/v1/jobs/job-p", headers=AUTH)
    assert resp.status == 202 and (await resp.json())["status"] == "processing"
    [(subject, payload, _)] = js.published
    assert subject == "ai.control.cancel" and json.loads(payload)["job_id"] == "job-p"

    async def worker_finishes():
        await asyncio.sleep(0.3)
        st, rev = await store.get("job-p")
        await store.update("job-p", st.model_copy(update={"status": JobStatus.CANCELLED}), rev)
    finisher = asyncio.create_task(worker_finishes())
    resp = await client.get("/v1/jobs/job-p?wait=3", headers=AUTH)
    await finisher
    assert resp.status == 200 and (await resp.json())["status"] == "cancelled"


async def test_delete_completed_is_409(cgw):
    client, store, _ = cgw
    result = JobResult(job_id="job-c", output="x", attempt=1, llm_attempts=1, duration_ms=1, worker_id="w")
    await store.put("job-c", JobState(status=JobStatus.COMPLETED, worker_id="w", attempts=1, result=result,
                                      result_stored=True))
    resp = await client.delete("/v1/jobs/job-c", headers=AUTH)
    assert resp.status == 409 and (await resp.json())["status"] == "completed"


async def test_delete_unknown_job_tombstone_and_repeat_is_idempotent(cgw):
    client, _, _ = cgw
    assert (await client.delete("/v1/jobs/job-n", headers=AUTH)).status == 200
    resp = await client.delete("/v1/jobs/job-n", headers=AUTH)
    assert resp.status == 200 and (await resp.json())["status"] == "cancelled"
    assert (await client.delete("/v1/jobs/BAD%20ID", headers=AUTH)).status == 400
