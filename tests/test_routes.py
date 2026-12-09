"""Langkah 4 (V3): schema v2, tabel rute, routing gateway, dan cek rute di worker."""

import json

import pytest
from aiohttp.test_utils import TestClient, TestServer

from ai_worker.errors import StartupError
from ai_worker.gateway import Gateway
from ai_worker.models import JobState, JobStatus, parse_job
from ai_worker.routes import RouteError, RouteTable, subject_matches
from ai_worker.state import JobStateStore
from ai_worker.worker import Worker
from conftest import FakeJS, FakeKV, FakeMsg, job, make_settings, ok_response

STREAM = ["jobs.ai.>"]
TABLE = {
    "general": {"subject": "jobs.ai.process", "backend_id": "vm100-gptoss"},
    "analysis": {"subject": "jobs.ai.kind.analysis", "backend_id": "pc-qwen"},
    "coding": {"subject": "jobs.ai.kind.coding", "backend_id": "pc-qwen"},
    "embedding": {"subject": "jobs.ai.kind.embedding", "backend_id": "embed", "task": "embedding"},
}
AUTH = {"X-API-Key": "secret"}


def parse(data: dict):
    return parse_job(json.dumps(data).encode(), max_bytes=1 << 20, max_tokens_cap=4096)


# ------------------------------------------------------------------- schema v2
def test_v1_job_unchanged():
    j = parse(job())
    assert j.schema_version == 1 and j.kind is None and j.task is None and j.input is None
    assert "kind" not in json.loads(j.model_dump_json(exclude_none=True))


def test_v2_fields_parse():
    j = parse(job(schema_version=2, kind="coding", task="chat"))
    assert (j.schema_version, j.kind, j.task) == (2, "coding", "chat")
    e = parse({"job_id": "e1", "schema_version": 2, "task": "embedding", "input": ["a", "b"]})
    assert e.is_embedding and e.input == ["a", "b"]


@pytest.mark.parametrize("data,msg", [
    (job(kind="coding"), "butuh schema_version 2"),  # v1 + field v2
    (job(task="chat"), "butuh schema_version 2"),
    (job(schema_version=2, kind="Coding"), "kind"),  # pola kind
    ({"job_id": "e", "schema_version": 2, "task": "embedding"}, "butuh 'input'"),
    ({"job_id": "e", "schema_version": 2, "task": "embedding", "input": ["a"], "prompt": "x"}, "tidak memakai"),
    (job(schema_version=2, input=["a"]), "hanya untuk task 'embedding'"),
    ({"job_id": "e", "schema_version": 2, "task": "embedding", "input": ["x"] * 257}, "input"),
])
def test_v2_invalid(data, msg):
    with pytest.raises(Exception, match=msg):
        parse(data)


def test_explicit_null_v2_field_is_pure_v1():
    j = parse(job(kind=None))
    assert j.schema_version == 1
    assert set(json.loads(j.model_dump_json(exclude_none=True))) == {"schema_version", "job_id", "prompt",
                                                                       "params", "metadata"}


# ------------------------------------------------------------------ tabel rute
def test_route_table_parses_example():
    t = RouteTable.parse(json.dumps(TABLE), stream_subjects=STREAM)
    assert t.get("coding").backend_id == "pc-qwen" and t.get("embedding").task == "embedding"
    assert t.kind_for_subject("jobs.ai.process") == "general"
    assert [r["kind"] for r in t.public_view()] == ["analysis", "coding", "embedding", "general"]


@pytest.mark.parametrize("table,msg", [
    ({"dlq": {"subject": "jobs.ai.kind.dlq", "backend_id": "a"}}, "dicadangkan"),
    ({"events": {"subject": "jobs.ai.kind.events", "backend_id": "a"}}, "dicadangkan"),
    ({"x": {"subject": "jobs.ai.kind.x", "backend_id": "a"}}, "tidak valid"),  # kind terlalu pendek
    ({"coding": {"subject": "jobs.ai.completed", "backend_id": "a"}}, "dicadangkan"),
    ({"coding": {"subject": "jobs.ai.process", "backend_id": "a"}}, "hanya untuk rute 'general'"),
    ({"general": {"subject": "jobs.ai.heavy", "backend_id": "a"}}, "hanya untuk rute 'heavy'"),
    ({"coding": {"subject": "jobs.ai.kind.koding", "backend_id": "a"}}, "subject harus"),
    ({"coding": {"subject": "jobs.ai.kind.coding", "backend_id": "A"}}, "backend_id"),
    ({"coding": {"subject": "jobs.ai.kind.coding", "backend_id": "a", "url": "http://x"}}, "url"),
    ({}, "tidak kosong"),
])
def test_route_table_rejects(table, msg):
    with pytest.raises(RouteError, match=msg):
        RouteTable.parse(json.dumps(table), stream_subjects=STREAM)


def test_route_subject_must_be_covered_by_stream():
    with pytest.raises(RouteError, match="tidak tercakup"):
        RouteTable.parse(json.dumps(TABLE), stream_subjects=["jobs.ai.process", "jobs.ai.kind.coding"])
    RouteTable.parse(json.dumps({"coding": TABLE["coding"]}), stream_subjects=["jobs.ai.kind.*"])


def test_protected_subjects_from_settings_rejected():
    with pytest.raises(RouteError, match="dicadangkan"):
        RouteTable.parse(json.dumps({"coding": TABLE["coding"]}), stream_subjects=STREAM,
                         protected_subjects=("jobs.ai.kind.coding",))


@pytest.mark.parametrize("pattern,subject,ok", [
    ("jobs.ai.>", "jobs.ai.kind.coding", True), ("jobs.ai.>", "jobs.ai", False),
    ("jobs.ai.*", "jobs.ai.process", True), ("jobs.ai.*", "jobs.ai.kind.coding", False),
    ("jobs.ai.process", "jobs.ai.process", True), ("jobs.ai.process", "jobs.ai.heavy", False),
])
def test_subject_matches(pattern, subject, ok):
    assert subject_matches(pattern, subject) is ok


def test_settings_load_routes(tmp_path):
    f = tmp_path / "routes.json"
    f.write_text(json.dumps(TABLE))
    s = make_settings(routes_file=str(f), nats_subject="jobs.ai.kind.coding")
    assert s.served_kind == "coding" and s.route_table.get("general").subject == "jobs.ai.process"
    assert make_settings().route_table is None and make_settings().served_kind is None
    with pytest.raises(ValueError, match="bukan keduanya"):
        make_settings(routes_file=str(f), routes_json=json.dumps(TABLE))
    with pytest.raises(ValueError, match="DEFAULT_KIND"):
        make_settings(routes_json=json.dumps({"coding": TABLE["coding"]}))
    with pytest.raises(ValueError, match="dicadangkan"):
        make_settings(routes_json=json.dumps({"dlq": TABLE["coding"]}))


# ------------------------------------------------------------------- gateway
async def _client(**settings):
    s = make_settings(gateway_api_key="secret", gateway_max_wait=5, **settings)
    js = FakeJS()
    client = TestClient(TestServer(Gateway(s, JobStateStore(FakeKV()), js).app()))
    await client.start_server()
    return client, js


@pytest.fixture
async def routed():
    client, js = await _client(routes_json=json.dumps(TABLE))
    yield client, js
    await client.close()


@pytest.fixture
async def plain():
    client, js = await _client()
    yield client, js
    await client.close()


async def test_gateway_routes_known_kind_as_v2(routed):
    client, js = routed
    resp = await client.post("/v1/jobs", json={"job_id": "c1", "prompt": "x", "kind": "coding"}, headers=AUTH)
    assert resp.status == 202
    subject, payload, _ = js.published[0]
    body = json.loads(payload)
    assert subject == "jobs.ai.kind.coding" and body["kind"] == "coding" and body["schema_version"] == 2


async def test_gateway_without_kind_goes_to_default_route_as_pure_v1(routed):
    client, js = routed
    for i, extra in enumerate(({}, {"kind": None})):
        resp = await client.post("/v1/jobs", json={"job_id": f"d{i}", "prompt": "x", **extra}, headers=AUTH)
        assert resp.status == 202
        subject, payload, _ = js.published[i]
        body = json.loads(payload)
        assert subject == "jobs.ai.process" and body["schema_version"] == 1 and "kind" not in body


async def test_gateway_unknown_kind_400(routed):
    client, js = routed
    resp = await client.post("/v1/jobs", json={"job_id": "u1", "prompt": "x", "kind": "gambar"}, headers=AUTH)
    assert resp.status == 400 and "tidak dikenal" in (await resp.json())["error"]
    assert not js.published


async def test_gateway_explicit_v1_with_kind_400(routed):
    client, js = routed
    resp = await client.post("/v1/jobs", json={"job_id": "v1", "prompt": "x", "kind": "coding",
                                               "schema_version": 1}, headers=AUTH)
    assert resp.status == 400 and "schema_version 2" in (await resp.json())["error"]
    assert not js.published


async def test_gateway_routes_list(routed, plain):
    body = await (await routed[0].get("/v1/routes", headers=AUTH)).json()
    assert body["routing"] is True and body["default_kind"] == "general"
    assert {r["kind"] for r in body["routes"]} == set(TABLE)
    assert all(set(r) == {"kind", "subject", "backend_id", "task", "provider", "data_class", "escalate", "cloud_quota"}
               for r in body["routes"])
    assert await (await plain[0].get("/v1/routes", headers=AUTH)).json() == {
        "routing": False, "default_kind": None, "routes": []}
    assert (await routed[0].get("/v1/routes")).status == 401


async def test_gateway_without_routes_behaves_v1(plain):
    client, js = plain
    resp = await client.post("/v1/jobs", json={"job_id": "p1", "prompt": "x"}, headers=AUTH)
    assert resp.status == 202 and js.published[0][0] == "jobs.ai.process"
    resp = await client.post("/v1/jobs", json={"job_id": "p2", "prompt": "x", "kind": "coding"}, headers=AUTH)
    assert resp.status == 400 and "routing tidak dikonfigurasi" in (await resp.json())["error"]
    assert len(js.published) == 1


# -------------------------------------------------------------------- worker
async def test_wrong_route_goes_to_dlq(make_harness):
    s = make_settings(routes_json=json.dumps(TABLE), nats_subject="jobs.ai.kind.coding")
    h = make_harness(ok_response(), settings_obj=s)
    msg = FakeMsg(job(schema_version=2, kind="analysis"), subject="jobs.ai.kind.coding")
    await h.processor.handle(msg)
    assert msg.actions == [("term", None)] and h.llm.calls == 0
    assert h.js.on(s.nats_dlq_subject)[0]["reason"] == "wrong_route"


async def test_wrong_route_marks_gateway_queued_state_failed(make_harness):
    s = make_settings(routes_json=json.dumps(TABLE), nats_subject="jobs.ai.kind.coding")
    h = make_harness(ok_response(), settings_obj=s)
    await h.store.claim("job-1", JobState(status=JobStatus.QUEUED, worker_id="gateway"), None)
    await h.processor.handle(FakeMsg(job(schema_version=2, kind="analysis"), subject="jobs.ai.kind.coding"))
    st, _ = await h.store.get("job-1")
    assert st.status == JobStatus.FAILED and st.error.startswith("wrong_route:")


async def test_own_route_and_kindless_jobs_are_processed(make_harness, tmp_path):
    s = make_settings(routes_json=json.dumps(TABLE), nats_subject="jobs.ai.kind.coding",
                      output_dir=str(tmp_path))
    h = make_harness(ok_response(), ok_response(), settings_obj=s)
    for i, extra in enumerate(({"schema_version": 2, "kind": "coding"}, {})):
        msg = FakeMsg(job(f"r{i}", **extra), subject="jobs.ai.kind.coding")
        await h.processor.handle(msg)
        assert msg.actions[-1] == ("ack", None)
    assert h.llm.calls == 2


async def test_worker_without_route_accepts_any_kind(make_harness, tmp_path):
    h = make_harness(ok_response(), settings_obj=make_settings(output_dir=str(tmp_path)))
    msg = FakeMsg(job(schema_version=2, kind="coding"))
    await h.processor.handle(msg)
    assert msg.actions[-1] == ("ack", None) and h.llm.calls == 1


@pytest.mark.parametrize("extra,msg", [
    ({"worker_route": "coding", "nats_subject": "jobs.ai.process"}, "NATS_SUBJECT"),
    ({"worker_route": "gambar", "nats_subject": "jobs.ai.process"}, "tidak ada di tabel"),
    ({"worker_route": "coding", "nats_subject": "jobs.ai.kind.coding", "backend_id": "vm100-gptoss"}, "BACKEND_ID"),
])
def test_worker_route_mismatch_is_startup_error(extra, msg):
    w = Worker(make_settings(routes_json=json.dumps(TABLE), **extra))
    with pytest.raises(StartupError, match=msg):
        w.check_route()


def test_worker_route_ok_and_without_table():
    Worker(make_settings(routes_json=json.dumps(TABLE), worker_route="coding",
                         nats_subject="jobs.ai.kind.coding", backend_id="pc-qwen")).check_route()
    w = Worker(make_settings(worker_route="coding"))  # tanpa tabel: hanya dipakai untuk wrong_route
    w.check_route()
    assert w.s.served_kind == "coding"


def test_example_routes_file_is_valid():
    from pathlib import Path

    raw = (Path(__file__).parent.parent / "examples" / "routes.example.json").read_text()
    t = RouteTable.parse(raw, stream_subjects=STREAM)
    assert t.get("heavy").subject == "jobs.ai.heavy" and t.get("embedding").task == "embedding"
