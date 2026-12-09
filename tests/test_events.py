"""Langkah 8a-2: event job `ai.events.job.<status>` (best-effort), stream AI_EVENTS, field registry baru."""

import json
from types import SimpleNamespace

from nats.js.errors import NotFoundError
from test_agent_runner import Alerts, FakeExecutor
from test_agent_runner import job as run_job
from test_agent_runner import make_settings as runner_settings
from test_escalation import CLOUD_SUBJECT, cloud_settings, esc_job, length_error, local

from agent_runner.processor import RunProcessor, RunStateStore
from agent_runner.sandbox import InfraError
from ai_common import events as ev
from ai_common.events import EventPublisher, ensure_events_stream
from ai_worker.dlq import DeadLetterPublisher
from ai_worker.errors import PermanentJobError, TransientLLMError
from ai_worker.registry import InstanceRegistry
from conftest import FakeJS, FakeKV, FakeMsg, job, make_settings, ok_response

PREFIX = "ai.events.job."


def events(js) -> list[dict]:
    return [json.loads(p) for s, p, _ in js.published if s.startswith(PREFIX)]


def statuses(js) -> list[str]:
    return [e["status"] for e in events(js)]


def on(settings_kw, tmp_path, **kw):
    return make_settings(output_dir=str(tmp_path / "out"), events_enabled=True, **settings_kw, **kw)


# ------------------------------------------------------------------ publisher
async def test_disabled_publisher_publishes_nothing():
    js = FakeJS()
    pub = EventPublisher(js, enabled=False, source="ai_worker", worker_id="w")
    await pub.emit("completed", job_id="j", attempt=1)
    assert js.published == []


async def test_event_subject_payload_and_dedup_header():
    js = FakeJS()
    pub = EventPublisher(js, enabled=True, source="ai_worker", worker_id="w", backend_id="pc-qwen")
    await pub.emit("completed", job_id="j-1", attempt=2, kind="heavy", duration_ms=1500, model="m")
    [(subject, payload, headers)] = js.published
    body = json.loads(payload)
    assert subject == "ai.events.job.completed"
    assert headers == {"Nats-Msg-Id": "j-1:heavy:completed:2"} and body["event_id"] == "j-1:heavy:completed:2"
    assert body["job_id"] == "j-1" and body["status"] == "completed" and body["attempt"] == 2
    assert body["source"] == "ai_worker" and body["worker_id"] == "w" and body["backend_id"] == "pc-qwen"
    assert body["kind"] == "heavy" and body["duration_ms"] == 1500 and body["model"] == "m"
    assert body["schema_version"] == 1 and "ts" in body
    assert "reason" not in body  # field kosong tidak dikirim


async def test_publish_failure_is_swallowed_and_counted():
    js = FakeJS(fail_subjects={"ai.events.job.started"})
    pub = EventPublisher(js, enabled=True, source="ai_worker", worker_id="w")
    before = ev.EVENTS_FAILED.labels("started")._value.get()
    await pub.emit("started", job_id="j", attempt=1)  # tidak melempar
    assert ev.EVENTS_FAILED.labels("started")._value.get() == before + 1


# ------------------------------------------------------------------ worker
async def test_completed_job_emits_started_then_completed(make_harness, tmp_path):
    s = on({}, tmp_path, backend_id="vm100-gptoss")
    h = make_harness(ok_response("hasil"), settings_obj=s)
    msg = FakeMsg(job("job-ok"))
    await h.processor.handle(msg)
    assert msg.final == "ack" and statuses(h.js) == ["started", "completed"]
    started, done = events(h.js)
    assert started["attempt"] == 1 and started["worker_id"] == "test-worker"
    assert done["model"] == "test-model" and done["duration_ms"] >= 0 and done["backend_id"] == "vm100-gptoss"


async def test_duplicate_replay_emits_no_event(make_harness, tmp_path):
    h = make_harness(ok_response(), settings_obj=on({}, tmp_path))
    await h.processor.handle(FakeMsg(job("job-dup")))
    h.js.published.clear()
    dup = FakeMsg(job("job-dup"), num_delivered=2)
    await h.processor.handle(dup)
    assert dup.final == "ack" and statuses(h.js) == []


async def test_transient_failure_emits_retry_with_reason(make_harness, tmp_path):
    h = make_harness(TransientLLMError("503"), settings_obj=on({}, tmp_path))
    msg = FakeMsg(job("job-r"))
    await h.processor.handle(msg)
    assert msg.final == "nak" and statuses(h.js) == ["started", "retry"]
    assert events(h.js)[1]["reason"] == "llm_unavailable"


async def test_permanent_failure_emits_failed(make_harness, tmp_path):
    h = make_harness(PermanentJobError("HTTP 400"), settings_obj=on({}, tmp_path))
    msg = FakeMsg(job("job-f"))
    await h.processor.handle(msg)
    assert msg.final == "term" and statuses(h.js) == ["started", "failed"]
    assert events(h.js)[1]["reason"] == "permanent_failure"


async def test_invalid_job_with_readable_id_emits_failed(make_harness, tmp_path):
    h = make_harness(settings_obj=on({}, tmp_path))
    await h.processor.handle(FakeMsg({"job_id": "job-bad"}))  # tanpa prompt/messages
    assert statuses(h.js) == ["failed"] and events(h.js)[0]["reason"] == "invalid_job"


async def test_handoff_emits_escalated(make_harness, tmp_path):
    h = local(make_harness, tmp_path, length_error(), events_enabled=True)
    msg = FakeMsg(esc_job("job-e"))
    await h.processor.handle(msg)
    assert msg.final == "ack" and h.js.on(CLOUD_SUBJECT)
    assert statuses(h.js) == ["started", "escalated"]
    esc = events(h.js)[1]
    assert esc["escalated_from"] == "general" and esc["to_kind"] == "cloud-analysis"
    assert esc["reason"] == "local_length"


async def test_cloud_started_after_handoff_has_own_event_id(make_harness, tmp_path):
    """Attempt mulai ulang di rute cloud: event_id harus beda per kind, kalau tidak `started` cloud dibuang dedup."""
    h = local(make_harness, tmp_path, length_error(), events_enabled=True)
    await h.processor.handle(FakeMsg(esc_job("job-h")))
    [copy] = h.js.on(CLOUD_SUBJECT)
    cloud = make_harness(ok_response("dari cloud"), kv=h.kv,
                         settings_obj=cloud_settings(tmp_path).model_copy(update={"events_enabled": True}))
    await cloud.processor.handle(FakeMsg(copy, subject=CLOUD_SUBJECT))
    ids = [hd["Nats-Msg-Id"] for js in (h.js, cloud.js) for s, _, hd in js.published if s.startswith(PREFIX)]
    assert ids == ["job-h:general:started:1", "job-h:general:escalated:1",
                   "job-h:cloud-analysis:started:1", "job-h:cloud-analysis:completed:1"]
    assert len(set(ids)) == len(ids)


async def test_event_publish_failure_does_not_change_job_outcome(make_harness, tmp_path):
    js = FakeJS(fail_subjects={PREFIX + s for s in ("started", "completed")})
    h = make_harness(ok_response("tetap jadi"), settings_obj=on({}, tmp_path), js=js)
    msg = FakeMsg(job("job-x"))
    await h.processor.handle(msg)
    assert msg.final == "ack" and js.on("jobs.ai.completed")[0]["output"] == "tetap jadi"


async def test_events_off_by_default(make_harness, tmp_path):
    h = make_harness(ok_response(), settings_obj=make_settings(output_dir=str(tmp_path / "o")))
    await h.processor.handle(FakeMsg(job("job-default")))
    assert statuses(h.js) == []


# ------------------------------------------------------------------ agent-runner
def runner(tmp_path, *outcomes, **kw):
    kw.setdefault("repos", {"acme/app": {"url": "file:///dev/null", "profile": "node-postgres"}})
    s = runner_settings(tmp_path, events_enabled=True, **kw)
    js, kv = FakeJS(), FakeKV()
    p = RunProcessor(s, store=RunStateStore(kv), js=js, executor=FakeExecutor(s, *outcomes),
                     dlq=DeadLetterPublisher(js, s.nats_dlq_subject, 1), alerter=Alerts())
    return p, js


async def test_runner_emits_started_and_completed(tmp_path):
    p, js = runner(tmp_path, True)
    await p.handle(FakeMsg(run_job(), subject="jobs.agent.run"))
    assert statuses(js) == ["started", "completed"]
    assert events(js)[0]["source"] == "agent_runner" and events(js)[0]["worker_id"] == "runner-test"


async def test_runner_emits_retry_then_failed(tmp_path):
    p, js = runner(tmp_path, InfraError("docker down"), InfraError("docker down"))
    await p.handle(FakeMsg(run_job(), subject="jobs.agent.run", num_delivered=1))
    await p.handle(FakeMsg(run_job(), subject="jobs.agent.run", num_delivered=2))
    assert statuses(js) == ["started", "retry", "started", "failed"]
    assert events(js)[3]["reason"] == "infra_error" and events(js)[3]["attempt"] == 2


async def test_runner_duplicate_emits_no_event(tmp_path):
    p, js = runner(tmp_path, True)
    await p.handle(FakeMsg(run_job(), subject="jobs.agent.run"))
    js.published.clear()
    await p.handle(FakeMsg(run_job(), subject="jobs.agent.run", num_delivered=2))
    assert statuses(js) == []


# ------------------------------------------------------------------ stream & registry
class StreamJS:
    def __init__(self, exists: bool) -> None:
        self.exists, self.added = exists, []

    async def stream_info(self, name):
        if not self.exists:
            raise NotFoundError
        return SimpleNamespace(config=SimpleNamespace(name=name))

    async def add_stream(self, **cfg):
        self.added.append(cfg)


async def test_ensure_events_stream_creates_with_limits():
    js = StreamJS(exists=False)
    assert await ensure_events_stream(js, "AI_EVENTS") is True
    [cfg] = js.added
    assert cfg["name"] == "AI_EVENTS" and cfg["subjects"] == ["ai.events.>"]
    assert cfg["max_age"] == 7 * 24 * 3600 and cfg["max_bytes"] == 1 << 30
    assert str(cfg["discard"]).lower().endswith("old")


async def test_ensure_events_stream_never_touches_existing():
    js = StreamJS(exists=True)
    assert await ensure_events_stream(js, "AI_EVENTS") is False and js.added == []


async def test_registry_record_has_routes_jobs_and_slots():
    kv = FakeKV()
    s = make_settings(worker_id="w-1", registry_interval=15)

    async def no_sleep(_):
        return None

    reg = InstanceRegistry(kv, s, sleep=no_sleep)
    await reg.register()
    await reg.refresh(2, jobs=[f"j-{i}" for i in range(30)], slots=1, routes=["heavy"])
    rec = json.loads(kv.data["w-1"].value)
    assert rec["inflight"] == 2 and rec["slots_held"] == 1 and rec["routes"] == ["heavy"]
    assert len(rec["inflight_jobs"]) == 20  # dibatasi
