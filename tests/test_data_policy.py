"""Langkah 13.1b: kebijakan data (rute cloud, data_class per job, klien gateway, source_client)."""

import json

import pytest
from aiohttp.test_utils import TestClient, TestServer

from ai_worker.clients import ClientError, ClientTable, key_hash
from ai_worker.errors import InvalidJobError, StartupError
from ai_worker.gateway import Gateway
from ai_worker.models import JobState, JobStatus, parse_job
from ai_worker.routes import RouteError, RouteTable
from ai_worker.state import JobStateStore
from ai_worker.worker import Worker
from conftest import FakeJS, FakeKV, FakeMsg, job, make_settings, ok_response

STREAM = ["jobs.ai.>"]
CLOUD = {"subject": "jobs.ai.cloud.analysis", "backend_id": "9router", "provider": "cloud", "data_class": "normal"}
TABLE = {
    "general": {"subject": "jobs.ai.process", "backend_id": "vm100-gptoss"},
    "analysis": {"subject": "jobs.ai.kind.analysis", "backend_id": "pc-qwen"},
    "cloud-analysis": CLOUD,
}
LEGACY = {"X-API-Key": "secret"}
CLOUD_KEY = {"Authorization": "Bearer cloud-key"}
LOCAL_ONLY_KEY = {"X-API-Key": "local-key"}
CLIENTS = {
    "n8n-cloud": {"key_sha256": key_hash("cloud-key"), "kinds": ["*", "cloud-analysis"]},
    "embed-only": {"key_sha256": key_hash("local-key"), "kinds": ["general"]},
}


def parse(data: dict):
    return parse_job(json.dumps(data).encode(), max_bytes=1 << 20, max_tokens_cap=4096)


def table(routes: dict) -> RouteTable:
    return RouteTable.parse(json.dumps(routes), stream_subjects=STREAM)


# ------------------------------------------------------------------- rute
def test_cloud_route_parses_with_defaults_local_and_sensitive():
    t = table(TABLE)
    assert t.get("cloud-analysis").is_cloud and t.get("cloud-analysis").data_class == "normal"
    assert t.get("analysis").provider == "local" and t.get("analysis").data_class == "sensitive"
    view = {r["kind"]: r for r in t.public_view()}
    assert view["cloud-analysis"]["provider"] == "cloud" and view["general"]["data_class"] == "sensitive"


@pytest.mark.parametrize("spec,msg", [
    ({**CLOUD, "data_class": "sensitive"}, "wajib data_class 'normal'"),
    ({k: v for k, v in CLOUD.items() if k != "data_class"}, "wajib data_class 'normal'"),
    ({**CLOUD, "subject": "jobs.ai.kind.cloud-analysis"}, "jobs.ai.cloud."),
    ({**CLOUD, "subject": "jobs.ai.cloud.a.b"}, "jobs.ai.cloud."),
    ({**CLOUD, "provider": "openai"}, "provider"),
])
def test_invalid_cloud_routes(spec, msg):
    with pytest.raises(RouteError, match=msg):
        table({"cloud-analysis": spec})


def test_local_route_may_not_use_cloud_prefix():
    with pytest.raises(RouteError, match=r"jobs\.ai\.kind\.analysis"):
        table({"analysis": {"subject": "jobs.ai.cloud.analysis", "backend_id": "pc-qwen"}})


# ------------------------------------------------------------------- schema 3
def test_schema3_fields():
    j = parse(job(schema_version=3, kind="cloud-analysis", data_class="normal"))
    assert j.schema_version == 3 and j.effective_data_class == "normal"
    assert parse(job()).effective_data_class == "sensitive"
    for v in (1, 2):
        with pytest.raises(InvalidJobError, match="schema_version 3"):
            parse(job(schema_version=v, data_class="normal"))
    with pytest.raises(InvalidJobError):
        parse(job(schema_version=3, data_class="public"))
    with pytest.raises(InvalidJobError):
        parse(job(schema_version=3, source_client="Bukan Nama"))


# ------------------------------------------------------------------- klien
def test_client_table_rules():
    routes = table(TABLE)
    t = ClientTable.parse(json.dumps(CLIENTS), legacy_key="secret", routes=routes)
    assert t.identify("cloud-key") == "n8n-cloud" and t.identify("secret") == "default"
    assert t.identify("salah") is None
    assert t.allows("n8n-cloud", "cloud-analysis", routes) and t.allows("n8n-cloud", "analysis", routes)
    assert not t.allows("default", "cloud-analysis", routes) and t.allows("default", "analysis", routes)
    assert t.allows("embed-only", "general", routes) and not t.allows("embed-only", "analysis", routes)
    assert not t.allows("anonymous", "cloud-analysis", routes) and t.allows("anonymous", "general", routes)
    assert t.allows("default", "apa-saja", None)  # gateway tanpa routing (v1)


@pytest.mark.parametrize("clients,msg", [
    ({"n8n": {"key_sha256": "abc"}}, "key_sha256"),
    ({"n8n": {"key_sha256": key_hash("k"), "kinds": ["gambar"]}}, "tidak ada di tabel rute"),
    ({"Bad Name": {"key_sha256": key_hash("k")}}, "nama klien"),
    ({"default": {"key_sha256": key_hash("k")}}, "dicadangkan"),
    ({"a": {"key_sha256": key_hash("secret")}}, "API key yang sama"),
    ({"n8n": {"key_sha256": key_hash("k"), "key": "k"}}, "key"),
])
def test_invalid_clients(clients, msg):
    with pytest.raises(ClientError, match=msg):
        ClientTable.parse(json.dumps(clients), legacy_key="secret", routes=table(TABLE))


def test_invalid_clients_fail_settings():
    with pytest.raises(ValueError, match="GATEWAY_CLIENTS_JSON"):
        make_settings(gateway_clients_json="{bukan json")


# ------------------------------------------------------------------- gateway
@pytest.fixture
async def gw():
    s = make_settings(gateway_api_key="secret", gateway_max_wait=5, routes_json=json.dumps(TABLE),
                      gateway_clients_json=json.dumps(CLIENTS))
    js = FakeJS()
    client = TestClient(TestServer(Gateway(s, JobStateStore(FakeKV()), js).app()))
    await client.start_server()
    yield client, js
    await client.close()


async def test_cloud_job_with_normal_data_class_is_routed_as_schema3(gw):
    client, js = gw
    resp = await client.post("/v1/jobs", json={"job_id": "c1", "prompt": "x", "kind": "cloud-analysis",
                                               "data_class": "normal", "source_client": "palsu"}, headers=CLOUD_KEY)
    assert resp.status == 202
    subject, payload, _ = js.published[0]
    body = json.loads(payload)
    assert subject == "jobs.ai.cloud.analysis" and body["schema_version"] == 3
    assert body["data_class"] == "normal" and body["source_client"] == "n8n-cloud"  # nilai klien ditimpa


@pytest.mark.parametrize("extra", [{}, {"data_class": "sensitive"}])
async def test_cloud_job_without_normal_is_403(gw, extra):
    client, js = gw
    resp = await client.post("/v1/jobs", json={"job_id": "c2", "prompt": "x", "kind": "cloud-analysis", **extra},
                             headers=CLOUD_KEY)
    body = await resp.json()
    assert resp.status == 403 and body["reason"] == "policy_violation" and "data_class" in body["error"]
    assert not js.published


async def test_legacy_key_cannot_use_cloud_kind(gw):
    client, js = gw
    resp = await client.post("/v1/jobs", json={"job_id": "c3", "prompt": "x", "kind": "cloud-analysis",
                                               "data_class": "normal"}, headers=LEGACY)
    assert resp.status == 403 and "tidak diizinkan" in (await resp.json())["error"]
    assert not js.published


async def test_named_client_limited_to_its_kinds(gw):
    client, js = gw
    ok = await client.post("/v1/jobs", json={"job_id": "e1", "prompt": "x", "kind": "general"},
                           headers=LOCAL_ONLY_KEY)
    no = await client.post("/v1/jobs", json={"job_id": "e2", "prompt": "x", "kind": "analysis"},
                           headers=LOCAL_ONLY_KEY)
    assert ok.status == 202 and no.status == 403 and len(js.published) == 1


async def test_legacy_jobs_unchanged(gw):
    client, js = gw
    resp = await client.post("/v1/jobs", json={"job_id": "l1", "prompt": "x", "kind": "analysis"}, headers=LEGACY)
    assert resp.status == 202
    body = json.loads(js.published[0][1])
    assert body["schema_version"] == 2 and "source_client" not in body and "data_class" not in body
    resp = await client.post("/v1/jobs", json={"job_id": "l2", "prompt": "x"}, headers=LEGACY)
    assert json.loads(js.published[1][1])["schema_version"] == 1


async def test_local_schema3_job_gets_source_client(gw):
    client, js = gw
    resp = await client.post("/v1/jobs", json={"job_id": "s1", "prompt": "x", "kind": "analysis",
                                               "data_class": "sensitive"}, headers=LEGACY)
    assert resp.status == 202
    assert json.loads(js.published[0][1])["source_client"] == "default"


async def test_unknown_key_401(gw):
    client, _ = gw
    assert (await client.get("/v1/routes", headers={"X-API-Key": "salah"})).status == 401
    assert (await client.get("/v1/routes", headers=CLOUD_KEY)).status == 200


async def test_gateway_without_any_key_is_open_but_local_only():
    s = make_settings(gateway_max_wait=5, routes_json=json.dumps(TABLE))
    js = FakeJS()
    client = TestClient(TestServer(Gateway(s, JobStateStore(FakeKV()), js).app()))
    await client.start_server()
    try:
        assert (await client.post("/v1/jobs", json={"job_id": "a1", "prompt": "x"})).status == 202
        resp = await client.post("/v1/jobs", json={"job_id": "a2", "prompt": "x", "kind": "cloud-analysis",
                                                   "data_class": "normal"})
        assert resp.status == 403
    finally:
        await client.close()


# ------------------------------------------------------------------- worker
def cloud_settings(tmp_path, **kw):
    base = dict(routes_json=json.dumps(TABLE), worker_route="cloud-analysis", nats_subject="jobs.ai.cloud.analysis",
                backend_id="9router", llm_provider="cloud", output_dir=str(tmp_path))
    base.update(kw)
    return make_settings(**base)


@pytest.mark.parametrize("extra", [{}, {"schema_version": 2, "kind": "cloud-analysis"},
                                   {"schema_version": 3, "kind": "cloud-analysis", "data_class": "sensitive"}])
async def test_cloud_worker_rejects_non_normal_jobs(make_harness, tmp_path, extra):
    s = cloud_settings(tmp_path)
    h = make_harness(ok_response(), settings_obj=s)
    msg = FakeMsg(job(**extra), subject="jobs.ai.cloud.analysis")
    await h.processor.handle(msg)
    assert msg.actions == [("term", None)] and h.llm.calls == 0
    assert h.js.on(s.nats_dlq_subject)[0]["reason"] == "policy_violation"


async def test_policy_violation_marks_gateway_queued_state_failed(make_harness, tmp_path):
    s = cloud_settings(tmp_path)
    h = make_harness(ok_response(), settings_obj=s)
    await h.store.claim("job-1", JobState(status=JobStatus.QUEUED, worker_id="gateway"), None)
    await h.processor.handle(FakeMsg(job(), subject="jobs.ai.cloud.analysis"))
    st, _ = await h.store.get("job-1")
    assert st.status == JobStatus.FAILED and st.error.startswith("policy_violation:")


async def test_cloud_worker_processes_normal_job_and_records_client(make_harness, tmp_path):
    s = cloud_settings(tmp_path)
    h = make_harness(ok_response(), settings_obj=s)
    msg = FakeMsg(job(schema_version=3, kind="cloud-analysis", data_class="normal", source_client="n8n-cloud"),
                  subject="jobs.ai.cloud.analysis")
    await h.processor.handle(msg)
    assert msg.actions[-1] == ("ack", None) and h.llm.calls == 1
    assert h.js.on(s.nats_completed_subject)[0]["source_client"] == "n8n-cloud"


def test_worker_provider_must_match_route(tmp_path):
    Worker(cloud_settings(tmp_path)).check_route()
    with pytest.raises(StartupError, match="LLM_PROVIDER"):
        Worker(cloud_settings(tmp_path, llm_provider="local")).check_route()
    local = make_settings(routes_json=json.dumps(TABLE), worker_route="analysis",
                          nats_subject="jobs.ai.kind.analysis", llm_provider="cloud")
    with pytest.raises(StartupError, match="LLM_PROVIDER"):
        Worker(local).check_route()
    with pytest.raises(StartupError, match="butuh WORKER_ROUTE"):
        Worker(make_settings(llm_provider="cloud")).check_route()
