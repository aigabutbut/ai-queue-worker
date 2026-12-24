"""Langkah 13.3: field rute `escalate` / `cloud_quota`, validasi saat load, dan schema 3 untuk eskalasi."""

import json

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from ai_worker.errors import InvalidJobError, StartupError
from ai_worker.gateway import Gateway
from ai_worker.models import DeadLetter, JobResult, JobState, JobStatus, parse_job
from ai_worker.routes import RouteError, RouteTable
from ai_worker.state import JobStateStore
from ai_worker.worker import Worker
from conftest import FakeJS, FakeKV, FakeMsg, make_settings, ok_response

STREAM = ["jobs.ai.>"]
CLOUD = {"subject": "jobs.ai.cloud.analysis", "backend_id": "9router", "provider": "cloud", "data_class": "normal",
         "cloud_quota": {"per_day": 50}}
ESC = {"to_kind": "cloud-analysis", "after_s": 60, "on": ["length"]}
GENERAL = {"subject": "jobs.ai.process", "backend_id": "vm100-gptoss", "data_class": "normal", "escalate": ESC}
TABLE = {"general": GENERAL, "cloud-analysis": CLOUD,
         "analysis": {"subject": "jobs.ai.kind.analysis", "backend_id": "pc-qwen"}}


def table(routes: dict) -> RouteTable:
    return RouteTable.parse(json.dumps(routes), stream_subjects=STREAM)


def parse(data: dict):
    return parse_job(json.dumps(data).encode(), max_bytes=1 << 20, max_tokens_cap=4096)


# ------------------------------------------------------------------- tabel rute
def test_route_with_escalate_and_quota_parses():
    t = table(TABLE)
    g = t.get("general")
    assert g.escalate.to_kind == "cloud-analysis" and g.escalate.after_s == 60 and g.escalate.on == ("length",)
    assert g.escalate.on_down_s is None
    assert t.get("cloud-analysis").cloud_quota.per_day == 50
    assert t.get("analysis").escalate is None and t.get("analysis").cloud_quota is None


def test_tables_without_new_fields_unchanged():
    t = table({"general": {"subject": "jobs.ai.process", "backend_id": "vm100-gptoss"}})
    view = t.public_view()[0]
    assert view["escalate"] is None and view["cloud_quota"] is None


def test_public_view_shows_new_fields():
    view = {r["kind"]: r for r in table(TABLE).public_view()}
    assert view["general"]["escalate"] == {"to_kind": "cloud-analysis", "after_s": 60.0, "on": ["length"],
                                           "on_down_s": None}
    assert view["cloud-analysis"]["cloud_quota"] == {"per_day": 50}


@pytest.mark.parametrize("routes,msg", [
    ({**TABLE, "general": {**GENERAL, "escalate": {**ESC, "to_kind": "tidak-ada"}}}, "tidak ada di tabel"),
    ({**TABLE, "general": {**GENERAL, "escalate": {**ESC, "to_kind": "analysis"}}}, "harus rute cloud"),
    ({**TABLE, "general": {**GENERAL, "escalate": {**ESC, "to_kind": "general"}}}, "harus rute cloud"),
    ({**TABLE, "general": {**GENERAL, "data_class": "sensitive"}}, "wajib data_class 'normal'"),
    ({**TABLE, "general": {k: v for k, v in GENERAL.items() if k != "data_class"}}, "wajib data_class 'normal'"),
    ({**TABLE, "general": {**GENERAL, "escalate": {**ESC, "on": []}}}, "on"),
    ({**TABLE, "general": {**GENERAL, "escalate": {**ESC, "on": ["down"]}}}, "on"),
    ({**TABLE, "general": {**GENERAL, "escalate": {**ESC, "on": ["length", "length"]}}}, "ganda"),
    ({**TABLE, "general": {**GENERAL, "escalate": {**ESC, "after_s": 0}}}, "after_s"),
    ({**TABLE, "general": {**GENERAL, "escalate": {**ESC, "on_down_s": 0}}}, "on_down_s"),
    ({**TABLE, "general": {**GENERAL, "escalate": {**ESC, "extra": 1}}}, "extra"),
    ({**TABLE, "general": {**GENERAL, "cloud_quota": {"per_day": 5}}}, "cloud_quota hanya"),
    ({**TABLE, "cloud-analysis": {**CLOUD, "cloud_quota": {"per_day": 0}}}, "per_day"),
    ({**TABLE, "cloud-analysis": {**CLOUD, "escalate": {**ESC, "to_kind": "cloud-b"}},
      "cloud-b": {**CLOUD, "subject": "jobs.ai.cloud.b"}}, "rute cloud tidak boleh"),
    ({**TABLE, "embedding": {"subject": "jobs.ai.kind.embedding", "backend_id": "vm100-embed", "task": "embedding",
                             "data_class": "normal", "escalate": ESC}}, "task"),
])
def test_invalid_escalation_tables(routes, msg):
    with pytest.raises(RouteError, match=msg):
        table(routes)


def test_escalation_target_must_not_escalate_itself():
    # Rute cloud ber-escalate sudah ditolak; rantai lokal → lokal → cloud juga mustahil karena target wajib cloud.
    with pytest.raises(RouteError):
        table({**TABLE, "cloud-analysis": {**CLOUD, "escalate": {**ESC, "to_kind": "cloud-analysis"}}})


def test_settings_reject_invalid_table():
    bad = {**TABLE, "general": {**GENERAL, "escalate": {**ESC, "to_kind": "analysis"}}}
    with pytest.raises(ValueError, match="harus rute cloud"):
        make_settings(routes_json=json.dumps(bad))


# --------------------------------------------------------- validasi start worker
def worker_settings(**kw):
    base = dict(routes_json=json.dumps(TABLE), worker_route="general", nats_subject="jobs.ai.process",
                backend_id="vm100-gptoss", job_timeout=300)
    base.update(kw)
    return make_settings(**base)


def test_worker_with_length_escalation_starts():
    Worker(worker_settings()).check_route()


def test_worker_after_s_must_be_below_job_timeout():
    with pytest.raises(StartupError, match="after_s"):
        Worker(worker_settings(job_timeout=60)).check_route()


def test_timeout_escalation_needs_cancel_verified():
    routes = {**TABLE, "general": {**GENERAL, "escalate": {**ESC, "on": ["timeout", "length"]}}}
    with pytest.raises(StartupError, match="LLM_CANCEL_VERIFIED"):
        Worker(worker_settings(routes_json=json.dumps(routes))).check_route()
    Worker(worker_settings(routes_json=json.dumps(routes), llm_cancel_verified=True)).check_route()


def test_other_workers_ignore_escalation_rules():
    # Gateway / worker rute lain tidak terikat after_s < JOB_TIMEOUT milik rute general.
    Worker(make_settings(routes_json=json.dumps(TABLE), worker_route="analysis", nats_subject="jobs.ai.kind.analysis",
                         backend_id="pc-qwen", job_timeout=30)).check_route()


# ------------------------------------------------------------------- schema 3
def test_schema3_routing_and_escalation_fields_round_trip():
    job = parse({"schema_version": 3, "job_id": "e1", "prompt": "x", "data_class": "normal",
                 "routing": {"escalate_on_fail": True}, "escalated_from": "general",
                 "escalate_reason": "local_length", "local_attempts": 1})
    assert job.routing.escalate_on_fail and job.escalated_from == "general" and job.local_attempts == 1
    again = parse(json.loads(job.model_dump_json(exclude_none=True)))
    assert again == job


def test_routing_default_off():
    job = parse({"schema_version": 3, "job_id": "e2", "prompt": "x", "routing": {}})
    assert job.routing.escalate_on_fail is False


@pytest.mark.parametrize("extra,msg", [
    ({"schema_version": 2, "routing": {"escalate_on_fail": True}}, "schema_version 3"),
    ({"routing": {"escalate_on_fail": True}}, "schema_version 3"),
    ({"schema_version": 2, "escalated_from": "general"}, "schema_version 3"),
    ({"schema_version": 3, "routing": {"escalate_on_fail": True}}, "data_class 'normal'"),
    ({"schema_version": 3, "data_class": "sensitive", "routing": {"escalate_on_fail": True}}, "data_class 'normal'"),
    ({"schema_version": 3, "data_class": "normal", "escalate_reason": "lokal_mati"}, "escalate_reason"),
    ({"schema_version": 3, "data_class": "normal", "local_attempts": -1}, "local_attempts"),
    ({"schema_version": 3, "data_class": "normal", "routing": {"escalate_on_fail": True, "x": 1}}, "routing"),
])
def test_schema3_escalation_invalid(extra, msg):
    with pytest.raises(InvalidJobError, match=msg):
        parse({"job_id": "e3", "prompt": "x", **extra})


def test_schema1_and_2_unchanged():
    assert parse({"job_id": "a", "prompt": "x"}).routing is None
    assert parse({"schema_version": 2, "job_id": "b", "prompt": "x", "kind": "general"}).escalated_from is None


def test_state_result_dlq_carry_escalation_fields():
    st = JobState(status=JobStatus.QUEUED, worker_id="w", escalated_from="general", escalated_to="cloud-analysis",
                  escalate_reason="local_timeout", local_attempts=2)
    assert JobState.model_validate_json(st.model_dump_json()) == st
    res = JobResult(job_id="j", output="o", attempt=1, llm_attempts=1, duration_ms=1, worker_id="w",
                    escalated_from="general", escalate_reason="local_length", local_attempts=1)
    assert json.loads(res.model_dump_json())["escalate_reason"] == "local_length"
    plain = JobResult(job_id="j", output="o", attempt=1, llm_attempts=1, duration_ms=1, worker_id="w")
    assert plain.escalated_from is None and plain.local_attempts is None
    dl = DeadLetter(job_id="j", reason="r", error="e", attempts=1, delivery_count=1, worker_id="w",
                    original_subject="s", stream_sequence=None, original_payload="{}", escalated_from="general")
    assert dl.escalated_from == "general" and dl.escalate_reason is None


# ------------------------------------------------------------------- gateway
@pytest.fixture
async def gw():
    s = make_settings(routes_json=json.dumps(TABLE), default_kind="general", gateway_api_key="secret",
                      gateway_max_wait=5)
    js = FakeJS()
    client = TestClient(TestServer(Gateway(s, JobStateStore(FakeKV()), js).app()))
    await client.start_server()
    yield client, js
    await client.close()


AUTH = {"X-API-Key": "secret"}


async def test_gateway_routes_list_includes_escalation(gw):
    client, _ = gw
    body = await (await client.get("/v1/routes", headers=AUTH)).json()
    view = {r["kind"]: r for r in body["routes"]}
    assert view["general"]["escalate"]["to_kind"] == "cloud-analysis"
    assert view["cloud-analysis"]["cloud_quota"] == {"per_day": 50}


async def test_gateway_routing_auto_schema3(gw):
    client, js = gw
    resp = await client.post("/v1/jobs", headers=AUTH, json={
        "job_id": "g1", "prompt": "x", "data_class": "normal", "routing": {"escalate_on_fail": True}})
    assert resp.status == 202
    sent = json.loads(js.published[0][1])
    assert sent["schema_version"] == 3 and sent["routing"] == {"escalate_on_fail": True}


@pytest.mark.parametrize("field,value", [("escalated_from", "general"), ("escalate_reason", "local_length"),
                                         ("local_attempts", 1)])
async def test_gateway_rejects_worker_only_fields(gw, field, value):
    client, js = gw
    resp = await client.post("/v1/jobs", headers=AUTH, json={
        "job_id": "g2", "prompt": "x", "schema_version": 3, "data_class": "normal", field: value})
    assert resp.status == 400 and field in (await resp.json())["error"]
    assert js.published == []


# ------------------------------------------------------------------- worker
async def test_escalated_job_result_carries_escalation_fields(make_harness, settings):
    h = make_harness(ok_response("dari cloud"))
    msg = FakeMsg(json.dumps({"schema_version": 3, "job_id": "esc-1", "prompt": "x", "data_class": "normal",
                              "escalated_from": "general", "escalate_reason": "local_length",
                              "local_attempts": 1}).encode())
    await h.processor.handle(msg)
    assert msg.final == "ack"
    out = h.js.on(settings.nats_completed_subject)[0]
    assert out["escalated_from"] == "general" and out["escalate_reason"] == "local_length"
    assert out["local_attempts"] == 1


# --------------------------------------------------------- backend lokal mati (13.6)
async def _submit(health, **extra):
    """(subject, job terkirim) untuk satu job `general`; health: status /health backend lokal, None = mati."""
    async def _health(_):
        return web.Response(status=health or 200)

    app = web.Application()
    app.router.add_get("/health", _health)
    backend = TestServer(app)
    await backend.start_server()
    url = str(backend.make_url("")).rstrip("/")
    if health is None:
        await backend.close()
    routes = {**TABLE, "general": {**GENERAL, "escalate": {**ESC, "on_down_s": 0.01}}}
    s = make_settings(routes_json=json.dumps(routes), default_kind="general", gateway_api_key="secret",
                      backend_id=GENERAL["backend_id"], llm_base_url=url)
    js, store = FakeJS(), JobStateStore(FakeKV())
    client = TestClient(TestServer(Gateway(s, store, js).app()))
    await client.start_server()
    try:
        body = {"job_id": "j1", "prompt": "x", "model": "lokal", "data_class": "normal",
                "routing": {"escalate_on_fail": True}, **extra}
        assert (await client.post("/v1/jobs", json=body, headers=AUTH)).status == 202
        assert (await client.post("/v1/jobs", json=body, headers=AUTH)).status == 202  # kirim ulang: tujuan sama
        assert js.published[0] == js.published[1]
        return js.published[0][0], json.loads(js.published[0][1]), js.published[0][2]
    finally:
        await client.close()
        if health is not None:
            await backend.close()


@pytest.mark.parametrize("health", [None, 503])
async def test_gateway_sends_job_to_cloud_when_backend_down(health):
    subject, sent, headers = await _submit(health)
    assert subject == CLOUD["subject"] and sent["kind"] == "cloud-analysis" and "model" not in sent
    assert sent["escalated_from"] == "general" and sent["escalate_reason"] == "local_down"
    assert headers == {"Nats-Msg-Id": "handoff-j1"}


@pytest.mark.parametrize(("health", "extra"), [
    (200, {}),  # backend sehat
    (None, {"routing": None}),  # pengirim tidak mengizinkan dioper
    (None, {"routing": None, "data_class": "sensitive"}),
])
async def test_gateway_keeps_job_local(health, extra):
    subject, sent, _ = await _submit(health, **extra)
    assert subject == GENERAL["subject"] and "escalated_from" not in sent
