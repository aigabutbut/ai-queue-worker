"""Langkah 13.4: hand-off eskalasi worker lokal → rute cloud (skenario E-* blueprint r4 §8)."""

import asyncio
import json

import pytest
from aiohttp.test_utils import TestClient, TestServer

from ai_worker.errors import LengthExhaustedError, TransientLLMError
from ai_worker.gateway import Gateway
from ai_worker.llm_client import LLMResponse
from ai_worker.models import JobState, JobStatus
from ai_worker.quota import CloudQuotaStore
from ai_worker.state import JobStateStore
from ai_worker.worker import Worker
from conftest import FakeJS, FakeKV, FakeMsg, job, make_settings, ok_response

CLOUD_SUBJECT = "jobs.ai.cloud.analysis"
NOON_WIB = 1796792400.0


def table(on=("timeout", "length"), per_day: int | None = 5, general_class: str = "normal") -> dict:
    cloud = {"subject": CLOUD_SUBJECT, "backend_id": "9router", "provider": "cloud", "data_class": "normal"}
    if per_day is not None:
        cloud["cloud_quota"] = {"per_day": per_day}
    general = {"subject": "jobs.ai.process", "backend_id": "vm100-gptoss", "data_class": general_class}
    if general_class == "normal":
        general["escalate"] = {"to_kind": "cloud-analysis", "after_s": 0.2, "on": list(on)}
    return {"general": general, "cloud-analysis": cloud}


def local_settings(tmp_path, routes=None, **kw):
    base = dict(routes_json=json.dumps(routes or table()), worker_route="general",
                nats_subject="jobs.ai.process", backend_id="vm100-gptoss", llm_cancel_verified=True,
                output_dir=str(tmp_path / "local"))
    base.update(kw)
    return make_settings(**base)


def cloud_settings(tmp_path, routes=None):
    return make_settings(routes_json=json.dumps(routes or table()), worker_route="cloud-analysis",
                         nats_subject=CLOUD_SUBJECT, backend_id="9router", llm_provider="cloud",
                         worker_id="cloud-worker", output_dir=str(tmp_path / "cloud"))


def esc_job(job_id="job-1", escalate=True, data_class="normal", **extra) -> dict:
    return job(job_id, schema_version=3, data_class=data_class, routing={"escalate_on_fail": escalate}, **extra)


def slow(seconds: float = 5):
    async def run():
        await asyncio.sleep(seconds)
        return ok_response("terlambat")
    return run


def length_error():
    return LengthExhaustedError("max_tokens (64) habis sebelum model menulis jawaban")


def quota(kv=None) -> CloudQuotaStore:
    return CloudQuotaStore(kv if kv is not None else FakeKV(), "Asia/Jakarta", clock=lambda: NOON_WIB)


def local(make_harness, tmp_path, *behaviours, routes=None, q="default", js=None, **kw):
    """Worker lokal rute `general` ber-eskalasi; publisher hand-off = FakeJS yang sama dengan sink/DLQ."""
    h = make_harness(*behaviours, settings_obj=local_settings(tmp_path, routes, **kw),
                     quota=quota() if q == "default" else q, js=js)
    h.processor._handoff_js = h.js
    return h


def handoffs(h):
    return h.js.on(CLOUD_SUBJECT)


async def run_cloud(make_harness, tmp_path, kv, payload, *behaviours, q=None):
    """Worker cloud memproses salinan job hasil hand-off (berbagi KV status job)."""
    c = make_harness(*(behaviours or (ok_response("dari cloud"),)), settings_obj=cloud_settings(tmp_path), kv=kv,
                     quota=q)
    msg = FakeMsg(payload, subject=CLOUD_SUBJECT)
    await c.processor.handle(msg)
    return c, msg


# ------------------------------------------------------------------ E-1 / E-11 timeout
async def test_e1_timeout_hands_off_once_and_cloud_completes(make_harness, tmp_path):
    q = quota()
    h = local(make_harness, tmp_path, slow(), q=q)
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "ack"
    [copy] = handoffs(h)
    assert copy["kind"] == "cloud-analysis" and copy["escalated_from"] == "general"
    assert copy["escalate_reason"] == "local_timeout" and copy["local_attempts"] == 1
    assert copy["routing"] == {"escalate_on_fail": False}
    assert [hd for s, _, hd in h.js.published if s == CLOUD_SUBJECT] == [{"Nats-Msg-Id": "handoff-job-1"}]
    state, _ = await h.store.get("job-1")
    assert state.status == JobStatus.QUEUED and state.worker_id == "handoff" and state.attempts == 0
    assert state.escalated_to == "cloud-analysis" and state.local_attempts == 1
    assert (await q.usage("cloud-analysis"))["used"] == 1

    c, cmsg = await run_cloud(make_harness, tmp_path, h.kv, copy)
    assert cmsg.final == "ack" and c.llm.calls == 1
    state, _ = await c.store.get("job-1")
    assert state.status == JobStatus.COMPLETED and state.attempts == 1  # E-11: jatah attempt cloud penuh
    assert state.escalated_from == "general" and state.local_attempts == 1
    [result] = c.js.on("jobs.ai.completed")
    assert result["output"] == "dari cloud" and result["escalate_reason"] == "local_timeout"


async def test_e11_local_attempt_three_keeps_full_cloud_budget(make_harness, tmp_path):
    h = local(make_harness, tmp_path, slow())
    await h.store.claim("job-1", JobState(status=JobStatus.RETRY_WAIT, worker_id="x", attempts=2), None)
    await h.processor.handle(FakeMsg(esc_job(), num_delivered=3))
    [copy] = handoffs(h)
    assert copy["local_attempts"] == 3
    state, _ = await h.store.get("job-1")
    assert state.attempts == 0 and state.timeouts == 0


# ------------------------------------------------------------------ E-2 / E-15 / E-3
@pytest.mark.parametrize("payload", [esc_job(escalate=False), job("job-1"),
                                     job("job-1", schema_version=3, data_class="normal")])
async def test_e2_without_flag_behaves_as_before(make_harness, tmp_path, payload):
    h = local(make_harness, tmp_path, length_error())
    msg = FakeMsg(payload)
    await h.processor.handle(msg)
    assert msg.final == "term" and handoffs(h) == []
    assert h.js.on("jobs.ai.dlq")[-1]["reason"] == "permanent_failure"


async def test_e15_sensitive_route_never_hands_off(make_harness, tmp_path):
    h = local(make_harness, tmp_path, length_error(), routes=table(general_class="sensitive"))
    await h.processor.handle(FakeMsg(job("job-1", schema_version=3, data_class="sensitive")))
    assert handoffs(h) == []


async def test_e3_llama_down_is_not_an_escalation(make_harness, tmp_path):
    h = local(make_harness, tmp_path, slow())
    h.llm.healthy = False
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "nak" and handoffs(h) == []
    state, _ = await h.store.get("job-1")
    assert state.status == JobStatus.RETRY_WAIT and state.escalated_to is None


# ------------------------------------------------------------------ E-7 length
async def test_e7a_empty_length_hands_off(make_harness, tmp_path):
    h = local(make_harness, tmp_path, length_error())
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "ack"
    assert handoffs(h)[0]["escalate_reason"] == "local_length"


async def test_e7b_content_with_length_completes_locally(make_harness, tmp_path):
    partial = LLMResponse(content="setengah", model="m", finish_reason="length", usage={}, attempts=1)
    h = local(make_harness, tmp_path, partial)
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "ack" and handoffs(h) == []
    assert h.js.on("jobs.ai.completed")[0]["finish_reason"] == "length"


async def test_e7c_empty_without_length_stays_transient(make_harness, tmp_path):
    h = local(make_harness, tmp_path, TransientLLMError("jawaban kosong (finish_reason=stop)"))
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "nak" and handoffs(h) == []


async def test_length_only_route_does_not_escalate_timeouts(make_harness, tmp_path):
    h = local(make_harness, tmp_path, slow(), routes=table(on=("length",)), job_timeout=0.3)
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "nak" and handoffs(h) == []
    state, _ = await h.store.get("job-1")
    assert state.timeouts == 1


# ------------------------------------------------------------------ E-4 lease dicuri
async def test_e4_lost_lease_does_not_publish(make_harness, tmp_path):
    h = local(make_harness, tmp_path)

    async def stolen():
        # Worker B mengklaim ulang job saat A masih inference (lease A kedaluwarsa).
        _, rev = await h.store.get("job-1")
        await h.store.update("job-1", JobState(status=JobStatus.PROCESSING, worker_id="B", attempts=2,
                                               lease_until=9e9), rev)
        raise length_error()
    h.llm.behaviours = [stolen]
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.actions == [("nak", None)] and handoffs(h) == []
    state, _ = await h.store.get("job-1")
    assert state.worker_id == "B"


# ------------------------------------------------------------------ E-5 / E-6 / E-16 publish
async def test_e5_publish_failure_naks_and_local_redelivery_completes(make_harness, tmp_path):
    q = quota()
    h = local(make_harness, tmp_path, length_error(), ok_response("lokal"), q=q,
              js=FakeJS(fail_subjects={CLOUD_SUBJECT}))
    m1 = FakeMsg(esc_job())
    await h.processor.handle(m1)
    assert m1.actions == [("nak", None)]
    state, _ = await h.store.get("job-1")
    assert state.status == JobStatus.QUEUED and state.escalated_to == "cloud-analysis"
    m2 = FakeMsg(esc_job(), num_delivered=2)
    await h.processor.handle(m2)
    assert m2.final == "ack"
    state, _ = await h.store.get("job-1")
    assert state.status == JobStatus.COMPLETED and len(h.js.on("jobs.ai.completed")) == 1
    assert (await q.usage("cloud-analysis"))["used"] == 1  # E-16: tidak di-refund, tidak dipesan ulang


class LostAckJS(FakeJS):
    """PubAck hand-off hilang, padahal pesannya sudah masuk stream."""

    async def publish(self, subject, payload=b"", timeout=None, stream=None, headers=None):
        ack = await super().publish(subject, payload, timeout, stream, headers)
        if subject == CLOUD_SUBJECT:
            raise TimeoutError("nats: timeout (PubAck hilang)")
        return ack


async def test_e6_lost_puback_local_and_cloud_complete_once(make_harness, tmp_path):
    q = quota()
    h = local(make_harness, tmp_path, length_error(), ok_response("lokal"), q=q, js=LostAckJS())
    await h.processor.handle(FakeMsg(esc_job()))
    [copy] = handoffs(h)
    m2 = FakeMsg(esc_job(), num_delivered=2)
    await h.processor.handle(m2)  # redelivery lokal menyelesaikan lebih dulu
    assert m2.final == "ack"
    c, cmsg = await run_cloud(make_harness, tmp_path, h.kv, copy)
    assert cmsg.final == "ack" and c.llm.calls == 0  # cloud melihat completed → replay, tanpa panggilan
    assert len(h.js.on("jobs.ai.completed")) == 1
    assert c.js.on("jobs.ai.completed")[0]["output"] == "lokal"  # replay hasil yang sama
    assert (await q.usage("cloud-analysis"))["used"] == 1


# ------------------------------------------------------------------ E-10 heartbeat
async def test_e10_late_heartbeat_does_not_rewrite_processing(make_harness, tmp_path):
    h = local(make_harness, tmp_path, length_error())
    seen = {}
    orig = h.processor._hand_off

    async def spy(msg, job_, lease, attempts, reason):
        seen["lease"] = lease
        return await orig(msg, job_, lease, attempts, reason)
    h.processor._hand_off = spy
    await h.processor.handle(FakeMsg(esc_job()))
    await h.processor._renew({"lease": seen["lease"], "cancel_reason": None})  # detak heartbeat terlambat
    state, _ = await h.store.get("job-1")
    assert state.status == JobStatus.QUEUED and state.escalated_from == "general"
    assert not state.lease_active()


# ------------------------------------------------------------------ E-12 kuota
async def test_e12_quota_exhausted_skips_escalation(make_harness, tmp_path):
    q = quota()
    await q.reserve("cloud-analysis", "lain", 1)
    h = local(make_harness, tmp_path, length_error(), routes=table(per_day=1), q=q)
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "term" and handoffs(h) == []
    assert h.js.on("jobs.ai.dlq")[-1]["reason"] == "permanent_failure"


async def test_timeout_with_quota_exhausted_counts_as_local_timeout(make_harness, tmp_path):
    q = quota()
    await q.reserve("cloud-analysis", "lain", 1)
    h = local(make_harness, tmp_path, slow(), routes=table(per_day=1), q=q)
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "nak" and handoffs(h) == []
    state, _ = await h.store.get("job-1")
    assert state.status == JobStatus.RETRY_WAIT and state.timeouts == 1


async def test_quota_store_missing_skips_escalation(make_harness, tmp_path):
    h = local(make_harness, tmp_path, length_error(), q=None)
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "term" and handoffs(h) == []


async def test_unlimited_cloud_route_needs_no_quota_store(make_harness, tmp_path):
    h = local(make_harness, tmp_path, length_error(), routes=table(per_day=None), q=None)
    msg = FakeMsg(esc_job())
    await h.processor.handle(msg)
    assert msg.final == "ack" and len(handoffs(h)) == 1


async def test_cloud_worker_does_not_count_handoff_reservation_twice(make_harness, tmp_path):
    kv = FakeKV()
    q = quota(kv)
    h = local(make_harness, tmp_path, length_error(), q=q)
    await h.processor.handle(FakeMsg(esc_job()))
    [copy] = handoffs(h)
    _c, cmsg = await run_cloud(make_harness, tmp_path, h.kv, copy, q=quota(kv))
    assert cmsg.final == "ack"
    assert await q.usage("cloud-analysis") == {"day": "20261209", "used": 1, "reserved_unconsumed": 0}


# ------------------------------------------------------------------ E-13 gateway
async def test_handoff_drops_local_model(make_harness, tmp_path):
    """Nama model lokal tidak ikut ke rute cloud (9router menolak model yang tidak dikenalnya, HTTP 403)."""
    h = local(make_harness, tmp_path, length_error())
    msg = FakeMsg(esc_job(model="qwen4-35b-a3b"))
    await h.processor.handle(msg)
    assert msg.final == "ack"
    [copy] = handoffs(h)
    assert "model" not in copy and copy["escalate_reason"] == "local_length"


async def test_e13_repost_after_handoff_goes_to_cloud_subject(tmp_path):
    s = make_settings(routes_json=json.dumps(table()), output_dir=str(tmp_path), gateway_api_key="k")
    js = FakeJS()
    store = JobStateStore(FakeKV())
    await store.claim("job-1", JobState(status=JobStatus.QUEUED, worker_id="handoff", escalated_from="general",
                                        escalated_to="cloud-analysis", escalate_reason="local_timeout",
                                        local_attempts=2), None)
    client = TestClient(TestServer(Gateway(s, store, js).app()))
    await client.start_server()
    try:
        resp = await client.post("/v1/jobs", json={"job_id": "job-1", "prompt": "halo", "data_class": "normal",
                                                   "routing": {"escalate_on_fail": True}},
                                 headers={"X-API-Key": "k"})
        assert resp.status == 202
    finally:
        await client.close()
    [(subject, payload, headers)] = js.published
    body = json.loads(payload)
    assert subject == CLOUD_SUBJECT and headers == {"Nats-Msg-Id": "handoff-job-1"}
    assert body["kind"] == "cloud-analysis" and body["escalated_from"] == "general"
    assert body["local_attempts"] == 2 and body["routing"] == {"escalate_on_fail": False}


async def test_repost_after_handoff_drops_local_model(tmp_path):
    s = make_settings(routes_json=json.dumps(table()), output_dir=str(tmp_path), gateway_api_key="k")
    js = FakeJS()
    store = JobStateStore(FakeKV())
    await store.claim("job-1", JobState(status=JobStatus.QUEUED, worker_id="handoff", escalated_from="general",
                                        escalated_to="cloud-analysis", escalate_reason="local_length",
                                        local_attempts=1), None)
    client = TestClient(TestServer(Gateway(s, store, js).app()))
    await client.start_server()
    try:
        resp = await client.post("/v1/jobs", json={"job_id": "job-1", "prompt": "halo", "data_class": "normal",
                                                   "model": "qwen4-35b-a3b", "routing": {"escalate_on_fail": True}},
                                 headers={"X-API-Key": "k"})
        assert resp.status == 202
    finally:
        await client.close()
    [(subject, payload, _)] = js.published
    assert subject == CLOUD_SUBJECT and "model" not in json.loads(payload)


async def test_repost_without_handoff_unchanged(tmp_path):
    s = make_settings(routes_json=json.dumps(table()), output_dir=str(tmp_path), gateway_api_key="k")
    js = FakeJS()
    client = TestClient(TestServer(Gateway(s, JobStateStore(FakeKV()), js).app()))
    await client.start_server()
    try:
        await client.post("/v1/jobs", json={"job_id": "job-1", "prompt": "halo"}, headers={"X-API-Key": "k"})
    finally:
        await client.close()
    assert js.published[0][0] == "jobs.ai.process" and js.published[0][2] == {"Nats-Msg-Id": "job-job-1"}


# ------------------------------------------------------------------ worker wiring (E-17 di test_route_policy)
def test_only_escalating_route_gets_handoff_publisher():
    w = Worker(make_settings(routes_json=json.dumps(table()), worker_route="general", nats_subject="jobs.ai.process",
                             backend_id="vm100-gptoss", llm_cancel_verified=True))
    assert w._escalates()
    w2 = Worker(make_settings(routes_json=json.dumps(table()), worker_route="cloud-analysis",
                              nats_subject=CLOUD_SUBJECT, backend_id="9router", llm_provider="cloud"))
    assert not w2._escalates()


def test_subject_matched_route_is_validated_without_worker_route():
    from ai_worker.errors import StartupError
    s = make_settings(routes_json=json.dumps(table()), nats_subject="jobs.ai.process", backend_id="vm100-gptoss")
    with pytest.raises(StartupError, match="LLM_CANCEL_VERIFIED"):
        Worker(s).check_route()
    Worker(make_settings(routes_json=json.dumps(table()), nats_subject="jobs.ai.process",
                         llm_cancel_verified=True)).check_route()
