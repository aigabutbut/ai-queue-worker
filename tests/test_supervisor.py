"""Supervisor V4 Langkah 9-1: read-only — aturan alert, siklus tick (Gatus, AI_BACKENDS, leader), API /v1/fleet."""

from __future__ import annotations

import json
from typing import Any

import pytest

from ai_supervisor.config import SupervisorSettings
from ai_supervisor.rules import (
    BackendStat,
    ConsumerStat,
    QuotaStat,
    RuleState,
    SlotStat,
    Snapshot,
    StreamStat,
    evaluate,
)
from ai_supervisor.service import Supervisor
from ai_worker.registry import WorkerRecord
from ai_worker.routes import RouteTable
from conftest import FakeKV

NOW = 1_800_000_000.0
ROUTES = RouteTable.parse(json.dumps({
    "general": {"subject": "jobs.ai.process", "backend_id": "vm100-gptoss", "task": "chat"},
    "heavy": {"subject": "jobs.ai.heavy", "backend_id": "pc-qwen", "task": "chat"},
}), stream_subjects=["jobs.ai.>"])


def settings(**kw: Any) -> SupervisorSettings:
    base: dict[str, Any] = {"supervisor_api_key": "kunci", "supervisor_id": "sup-test", "metrics_port": 0,
                            "backlog_threshold": 5, "backlog_minutes": 2, "dlq_alert_minutes": 10,
                            "orphan_slot_seconds": 60, "backend_fail_threshold": 2}
    base.update(kw)
    return SupervisorSettings(_env_file=None, **base)


def worker(wid: str, routes: list[str], *, until: float = NOW + 10_000) -> WorkerRecord:
    return WorkerRecord(worker_id=wid, instance_nonce="n", version="3.9.0", subject="s", durable="d",
                        concurrency=1, routes=routes, lease_until=until)


def snap(at: float = NOW, **kw: Any) -> Snapshot:
    base: dict[str, Any] = {
        "at": at, "routes": ROUTES,
        "workers": [worker("w-general", ["general"]), worker("w-heavy", ["heavy"])],
        "consumers": [ConsumerStat("ai-queue-worker", "jobs.ai.process", "general", 0, 0, 0)],
        "dlq_messages": 3, "streams": [StreamStat("AI_EVENTS", 100, 1000, 10, -1)],
        "slots": [], "backends": {}, "quotas": [], "errors": [],
    }
    base.update(kw)
    return Snapshot(**base)


def rules_of(alerts) -> list[str]:
    return sorted(a.rule for a in alerts)


# --------------------------------------------------------------------------- aturan

def test_healthy_fleet_has_no_alerts():
    assert evaluate(snap(), RuleState(), settings()) == []


def test_route_without_live_instance():
    s, st = settings(), RuleState()
    dead = snap(workers=[worker("w-general", ["general"]), worker("w-heavy", ["heavy"], until=NOW - 1)])
    alerts = evaluate(dead, st, s)
    assert rules_of(alerts) == ["route_no_instance"] and alerts[0].key == "heavy"
    assert "heavy" in alerts[0].text


def test_backlog_alerts_only_after_duration():
    s, st = settings(), RuleState()
    busy = [ConsumerStat("ai-queue-worker", "jobs.ai.process", "general", 9, 1, 0)]
    assert evaluate(snap(NOW, consumers=busy), st, s) == []
    assert evaluate(snap(NOW + 60, consumers=busy), st, s) == []
    alerts = evaluate(snap(NOW + 121, consumers=busy), st, s)
    assert rules_of(alerts) == ["backlog"] and "9" in alerts[0].text
    calm = [ConsumerStat("ai-queue-worker", "jobs.ai.process", "general", 1, 0, 0)]
    assert evaluate(snap(NOW + 130, consumers=calm), st, s) == []
    assert evaluate(snap(NOW + 140, consumers=busy), st, s) == [], "hitungan durasi mulai ulang"


def test_dlq_growth_alert_holds_then_clears():
    s, st = settings(), RuleState()
    assert evaluate(snap(NOW, dlq_messages=3), st, s) == [], "nilai awal bukan pertambahan"
    alerts = evaluate(snap(NOW + 30, dlq_messages=5), st, s)
    assert rules_of(alerts) == ["dlq_growth"] and "+2" in alerts[0].text
    assert rules_of(evaluate(snap(NOW + 300, dlq_messages=5), st, s)) == ["dlq_growth"]
    assert evaluate(snap(NOW + 631, dlq_messages=5), st, s) == []
    assert evaluate(snap(NOW + 660, dlq_messages=4), st, s) == [], "DLQ berkurang (dihapus) bukan alert"


def test_orphan_slot_needs_missing_holder_for_a_while():
    s, st = settings(), RuleState()
    ghost = [SlotStat("pc-qwen", 0, "w-hilang", "job-1", NOW + 600)]
    assert evaluate(snap(NOW, slots=ghost), st, s) == []
    alerts = evaluate(snap(NOW + 61, slots=ghost), st, s)
    assert rules_of(alerts) == ["orphan_slot"] and alerts[0].key == "pc-qwen.0"
    mine = [SlotStat("pc-qwen", 0, "w-heavy", "job-1", NOW + 600)]
    assert evaluate(snap(NOW + 62, slots=mine), st, s) == []
    expired = [SlotStat("pc-qwen", 1, "w-hilang", "job-2", NOW - 10)]
    assert evaluate(snap(NOW + 200, slots=expired), st, s) == [], "slot kedaluwarsa = bebas, bukan masalah"


def test_backend_down_after_consecutive_failures():
    s, st = settings(), RuleState()
    down = {"pc-qwen": BackendStat("pc-qwen", False, "HTTP 503")}
    assert evaluate(snap(NOW, backends=down), st, s) == []
    assert st.backend_since["pc-qwen"] == (True, NOW), "1 kali gagal belum dianggap down (AI_BACKENDS)"
    alerts = evaluate(snap(NOW + 30, backends=down), st, s)
    assert st.backend_since["pc-qwen"] == (False, NOW + 30)
    assert rules_of(alerts) == ["backend_down"] and "HTTP 503" in alerts[0].text
    up = {"pc-qwen": BackendStat("pc-qwen", True, "")}
    assert evaluate(snap(NOW + 60, backends=up), st, s) == []
    assert st.backend_since["pc-qwen"] == (True, NOW + 60)


def test_stream_fill_and_quota_thresholds():
    s, st = settings(), RuleState()
    alerts = evaluate(snap(streams=[StreamStat("AI_EVENTS", 850, 1000, 1, -1), StreamStat("AI_JOBS", 9, -1, 9, -1)],
                           quotas=[QuotaStat("cloud-analysis", 160, 200)]), st, s)
    assert rules_of(alerts) == ["cloud_quota", "stream_fill"]
    assert evaluate(snap(quotas=[QuotaStat("cloud-analysis", 159, 200)]), RuleState(), s) == []


def test_unreadable_source_is_an_alert_not_silence():
    alerts = evaluate(snap(errors=["consumers: timeout"], dlq_messages=None), RuleState(), settings())
    assert rules_of(alerts) == ["source_error"] and "consumers" in alerts[0].text


# --------------------------------------------------------------------------- tick, Gatus, AI_BACKENDS, leader

class FakeSource:
    def __init__(self, *snaps: Snapshot) -> None:
        self.snaps = list(snaps)

    async def snapshot(self) -> Snapshot:
        return self.snaps.pop(0) if len(self.snaps) > 1 else self.snaps[0]


class FakeGatus:
    def __init__(self) -> None:
        self.pushes: list[tuple[bool, str]] = []

    async def push(self, success: bool, error: str = "") -> bool:
        self.pushes.append((success, error))
        return True


async def test_tick_pushes_gatus_and_keeps_fleet_view():
    gatus = FakeGatus()
    dead = snap(workers=[worker("w-general", ["general"])])
    sup = Supervisor(settings(), FakeSource(snap(), dead), gatus=gatus, clock=lambda: NOW)
    await sup.tick()
    await sup.tick()
    assert gatus.pushes[0] == (True, "")
    assert gatus.pushes[1][0] is False and "heavy" in gatus.pushes[1][1]
    view = sup.fleet_view()
    assert view["leader"] is True and [a["rule"] for a in view["alerts"]] == ["route_no_instance"]
    route = {r["kind"]: r for r in view["routes"]}
    assert route["general"]["instances"] == ["w-general"] and route["heavy"]["instances"] == []


async def test_backends_written_only_when_enabled():
    up = {"pc-qwen": BackendStat("pc-qwen", True, "")}
    kv = FakeKV()
    off = Supervisor(settings(), FakeSource(snap(backends=up)), backends_kv=kv, clock=lambda: NOW)
    await off.tick()
    assert kv.data == {}
    on = Supervisor(settings(write_backends=True), FakeSource(snap(backends=up)), backends_kv=kv,
                    clock=lambda: NOW)
    await on.tick()
    rec = json.loads((await kv.get("pc-qwen")).value)
    assert rec["up"] is True and rec["since"] == NOW and rec["checked_at"] == NOW


async def test_only_one_leader_ticks():
    kv = FakeKV()
    gatus_a, gatus_b = FakeGatus(), FakeGatus()
    a = Supervisor(settings(supervisor_id="sup-a"), FakeSource(snap()), gatus=gatus_a, lease_kv=kv,
                   clock=lambda: NOW)
    b = Supervisor(settings(supervisor_id="sup-b"), FakeSource(snap()), gatus=gatus_b, lease_kv=kv,
                   clock=lambda: NOW)
    assert await a.step() is True
    assert await b.step() is False
    assert len(gatus_a.pushes) == 1 and gatus_b.pushes == []
    assert b.fleet_view()["leader"] is False


# --------------------------------------------------------------------------- HTTP

@pytest.fixture
async def http():
    from aiohttp.test_utils import TestClient, TestServer

    from ai_supervisor.http import SupervisorApi

    sup = Supervisor(settings(), FakeSource(snap()), clock=lambda: NOW)
    await sup.tick()
    client = TestClient(TestServer(SupervisorApi(sup, settings()).app()))
    await client.start_server()
    yield client
    await client.close()


async def test_fleet_needs_bearer_key(http):
    assert (await http.get("/healthz")).status == 200
    assert (await http.get("/v1/fleet")).status == 401
    assert (await http.get("/v1/fleet", headers={"Authorization": "Bearer salah"})).status == 401
    resp = await http.get("/v1/fleet", headers={"Authorization": "Bearer kunci"})
    body = await resp.json()
    assert resp.status == 200 and body["alerts"] == [] and body["dlq_messages"] == 3


def test_settings_require_api_key():
    with pytest.raises(ValueError):
        SupervisorSettings(_env_file=None, supervisor_api_key="")


# --------------------------------------------------------------------------- sumber NATS (fake JetStream)

class _NS:
    def __init__(self, **kw: Any) -> None:
        self.__dict__.update(kw)


class FakeFleetJS:
    """Cukup untuk NatsFleetSource: stream_info (+ subjects_filter), consumers_info."""

    def __init__(self, kvs: dict[str, FakeKV], consumers: list[Any], dlq: int) -> None:
        self.kvs, self._consumers, self._dlq = kvs, consumers, dlq

    async def stream_info(self, name: str, subjects_filter: str | None = None):
        if name.startswith("KV_"):
            bucket = name[3:]
            subjects = {f"$KV.{bucket}.{k}": 1 for k in self.kvs[bucket].data}
            return _NS(state=_NS(subjects=subjects, bytes=0, messages=len(subjects)),
                       config=_NS(max_bytes=-1, max_msgs=-1))
        if name == "AI_EVENTS":
            return _NS(state=_NS(subjects=None, bytes=900, messages=9), config=_NS(max_bytes=1000, max_msgs=-1))
        subjects = {"jobs.ai.dlq": self._dlq} if subjects_filter else None
        return _NS(state=_NS(subjects=subjects, bytes=50, messages=50), config=_NS(max_bytes=-1, max_msgs=-1))

    async def consumers_info(self, stream: str):
        return self._consumers


async def test_nats_source_builds_snapshot(tmp_path):
    import httpx

    from ai_supervisor.sources import NatsFleetSource

    reg, slots, quota = FakeKV(), FakeKV(), FakeKV()
    await reg.put("w-general", worker("w-general", ["general"]).model_dump_json().encode())
    await reg.put("rusak", b"bukan json")
    await slots.put("pc-qwen.cap", b'{"capacity": 1}')
    await slots.put("pc-qwen.0", json.dumps({"holder": "w-heavy", "job_id": "j1", "lease_until": NOW + 9}).encode())
    await slots.put("pc-qwen.1", b"{}")
    consumers = [_NS(name="ai-queue-worker", config=_NS(filter_subject="jobs.ai.process"), num_pending=4,
                     num_ack_pending=1, num_redelivered=0)]
    js = FakeFleetJS({"AI_WORKERS": reg, "AI_LLM_SLOTS": slots, "AI_CLOUD_QUOTA": quota}, consumers, dlq=7)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200 if request.url.host == "naik" else 503)

    s = settings(routes_json=json.dumps({"general": {"subject": "jobs.ai.process", "backend_id": "b1"}}),
                 backends_json=json.dumps({"naik": {"url": "http://naik:8080"}, "turun": {"url": "http://turun"}}))
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        src = NatsFleetSource(s, js, registry_kv=reg, slots_kv=slots, quota_kv=quota, http=http, clock=lambda: NOW)
        snap_ = await src.snapshot()
    assert snap_.errors == []
    assert [w.worker_id for w in snap_.workers] == ["w-general"]
    assert [(c.kind, c.pending) for c in snap_.consumers] == [("general", 4)]
    assert snap_.dlq_messages == 7
    assert [(f"{sl.backend_id}.{sl.index}", sl.holder) for sl in snap_.slots] \
        == [("pc-qwen.0", "w-heavy")]
    assert snap_.backends["naik"].up and not snap_.backends["turun"].up
    assert snap_.backends["turun"].detail == "HTTP 503"
    assert {st.name: st.max_bytes for st in snap_.streams} == {"AI_EVENTS": 1000, "AI_JOBS": -1}


async def test_nats_source_failure_becomes_error_entry():
    import httpx

    from ai_supervisor.sources import NatsFleetSource

    class Broken(FakeFleetJS):
        async def consumers_info(self, stream: str):
            raise TimeoutError

    reg = FakeKV()
    js = Broken({"AI_WORKERS": reg, "AI_LLM_SLOTS": FakeKV()}, [], dlq=0)
    async with httpx.AsyncClient() as http:
        src = NatsFleetSource(settings(), js, registry_kv=reg, slots_kv=None, quota_kv=None, http=http,
                              clock=lambda: NOW)
        snap_ = await src.snapshot()
    assert snap_.errors == ["consumers: TimeoutError"] and snap_.dlq_messages == 0


async def test_missing_registry_bucket_stops_start_but_others_are_optional():
    from nats.js.errors import BucketNotFoundError

    from ai_supervisor.__main__ import _bucket

    class NoBuckets:
        async def key_value(self, name):
            raise BucketNotFoundError

    assert await _bucket(NoBuckets(), "AI_LLM_SLOTS") is None
    with pytest.raises(OSError, match="AI_WORKERS"):
        await _bucket(NoBuckets(), "AI_WORKERS", required=True)
