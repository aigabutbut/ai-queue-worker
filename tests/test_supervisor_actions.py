"""V4 Langkah 9-2: replay DLQ Supervisor — hanya lewat API eksplisit, dry-run default."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest
from nats.js.errors import NotFoundError

from ai_supervisor.actions import ActionError, Actions, ReplayRequest, replay_job_id
from ai_supervisor.config import SupervisorSettings
from conftest import FakeKV

ROUTES = {"general": {"subject": "jobs.ai.process", "backend_id": "b1"},
          "heavy": {"subject": "jobs.ai.heavy", "backend_id": "pc"}}


def settings(**kw: Any) -> SupervisorSettings:
    base: dict[str, Any] = {"supervisor_api_key": "kunci", "supervisor_id": "sup-test", "metrics_port": 0,
                            "routes_json": json.dumps(ROUTES), "supervisor_actions_enabled": True}
    base.update(kw)
    return SupervisorSettings(**base)


def letter(job_id: str | None, *, subject: str = "jobs.ai.process", reason: str = "llm_error",
           payload: Any = None) -> bytes:
    if payload is None:
        payload = {"job_id": job_id, "prompt": "halo", "metadata": {"src": "uji"}}
    return json.dumps({
        "schema_version": 1, "job_id": job_id, "reason": reason, "error": "x", "attempts": 3, "delivery_count": 3,
        "worker_id": "w1", "original_subject": subject, "stream_sequence": 1,
        "original_payload": payload if isinstance(payload, str) else json.dumps(payload),
        "failed_at": "2026-12-10T01:00:00+00:00",
    }).encode()


class FakeJS:
    """Stream AI_JOBS berisi pesan DLQ (get_msg next_by_subj) + perekam publish."""

    def __init__(self, dlq: dict[int, bytes]) -> None:
        self.dlq = dlq
        self.published: list[tuple[str, dict, dict | None]] = []
        self.fail_publish = False

    async def get_msg(self, stream: str, seq: int | None = None, subject: str | None = None,
                      direct: bool = False, next: bool = False):
        assert stream == "AI_JOBS" and subject == "jobs.ai.dlq" and next
        for s in sorted(self.dlq):
            if s >= (seq or 1):
                return SimpleNamespace(seq=s, data=self.dlq[s])
        raise NotFoundError

    async def publish(self, subject: str, payload: bytes = b"", timeout: float | None = None,
                      stream: str | None = None, headers: dict | None = None):
        if self.fail_publish:
            raise TimeoutError
        self.published.append((subject, json.loads(payload), headers))
        return SimpleNamespace(seq=len(self.published), stream="AI_JOBS", duplicate=False)


def make(dlq: dict[int, bytes], **kw: Any) -> tuple[Actions, FakeJS, FakeKV]:
    js, state = FakeJS(dlq), FakeKV()
    return Actions(settings(**kw), js, state_kv=state), js, state


def test_replay_job_id_format_and_truncation():
    assert replay_job_id("job-1", 1) == "rp-1-job-1"
    rid = replay_job_id("a" * 128, 12)
    assert len(rid) == 128 and rid.startswith("rp-12-aaa")
    assert rid != replay_job_id("a" * 127 + "b", 12)  # dipotong + hash: tidak bertabrakan


async def test_dry_run_is_default_and_publishes_nothing():
    acts, js, state = make({5: letter("job-a"), 9: letter("job-b")})
    res = await acts.replay(ReplayRequest())
    assert res["dry_run"] is True and res["scanned"] == 2
    assert [(i["dlq_seq"], i["job_id"], i["new_job_id"], i["skip"]) for i in res["items"]] == [
        (5, "job-a", "rp-1-job-a", None), (9, "job-b", "rp-1-job-b", None)]
    assert js.published == [] and state.data == {}


async def test_real_replay_publishes_new_id_with_replay_of():
    acts, js, state = make({5: letter("job-a")})
    res = await acts.replay(ReplayRequest(dry_run=False, by="ricco"))
    assert res["items"][0]["new_job_id"] == "rp-1-job-a" and res["items"][0]["published"] is True
    [(subject, body, headers)] = js.published
    assert subject == "jobs.ai.process" and body["job_id"] == "rp-1-job-a" and body["prompt"] == "halo"
    assert body["metadata"] == {"src": "uji", "replay_of": "job-a", "replay_n": 1, "replay_dlq_seq": 5,
                                "replayed_by": "ricco"}
    assert headers == {"Nats-Msg-Id": "rp-1-job-a"}
    assert json.loads(state.data["replay.job-a"].value)["n"] == 1


async def test_counter_increments_and_replay_of_replay_keeps_base():
    acts, _, _ = make({5: letter("job-a")})
    await acts.replay(ReplayRequest(dry_run=False))
    # Pesan DLQ asli tetap ada: tanpa again, replay kedua dilewati (dry-run maupun nyata).
    for dry in (True, False):
        again = (await acts.replay(ReplayRequest(dry_run=dry)))["items"][0]
        assert again["skip"].startswith("sudah_direplay (rp-1-job-a)") and again["new_job_id"] is None
    assert (await acts.replay(ReplayRequest(dry_run=False, again=True)))["items"][0]["new_job_id"] == "rp-2-job-a"
    # Replay yang gagal lagi masuk DLQ dengan id rp-2-...; replay berikutnya tetap berbasis job asli.
    acts2, js2, state2 = make({8: letter("rp-2-job-a", payload={"job_id": "rp-2-job-a", "prompt": "halo",
                                                                 "metadata": {"replay_of": "job-a"}})})
    await state2.put("replay.job-a", json.dumps({"n": 2}).encode())
    assert (await acts2.replay(ReplayRequest(dry_run=False, again=True)))["items"][0]["new_job_id"] == "rp-3-job-a"
    assert js2.published[0][1]["metadata"]["replay_of"] == "job-a"


async def test_filters_and_limit():
    acts, _, _ = make({1: letter("a", reason="timeout"), 2: letter("b"), 3: letter("c"), 4: letter("d")})
    ids = lambda r: [i["job_id"] for i in r["items"]]  # noqa: E731
    assert ids(await acts.replay(ReplayRequest(reason="llm_error"))) == ["b", "c", "d"]
    assert ids(await acts.replay(ReplayRequest(job_ids=["d", "a"]))) == ["a", "d"]
    assert ids(await acts.replay(ReplayRequest(reason="llm_error", limit=2))) == ["b", "c"]


async def test_unreplayable_letters_are_reported_not_published():
    dlq = {1: b"bukan json", 2: letter(None, payload="{rusak"), 3: letter("x", subject="jobs.ai.lain"),
           4: letter("y", payload={"job_id": "y"}),  # tanpa prompt/messages → JobRequest tidak valid
           5: letter("z"), 6: letter("z")}  # duplikat dalam satu permintaan
    acts, js, _ = make(dlq)
    res = await acts.replay(ReplayRequest(dry_run=False))
    skip = {i["dlq_seq"]: i["skip"] for i in res["items"]}
    assert skip[1] == "dlq_rusak" and skip[2] == "payload_bukan_job" and skip[3] == "subjek_bukan_rute"
    assert skip[4].startswith("payload_tidak_valid") and skip[5] is None and skip[6] == "duplikat"
    assert [b["job_id"] for _, b, _ in js.published] == ["rp-1-z"]


async def test_publish_failure_reported_and_number_not_reused():
    acts, js, state = make({1: letter("a")})
    js.fail_publish = True
    res = await acts.replay(ReplayRequest(dry_run=False))
    assert res["items"][0]["published"] is False and "TimeoutError" in res["items"][0]["error"]
    assert json.loads(state.data["replay.a"].value)["n"] == 1


async def test_real_replay_needs_enable_flag_but_dry_run_works():
    acts, js, _ = make({1: letter("a")}, supervisor_actions_enabled=False)
    assert (await acts.replay(ReplayRequest()))["items"][0]["skip"] is None
    with pytest.raises(ActionError) as e:
        await acts.replay(ReplayRequest(dry_run=False))
    assert e.value.status == 403 and js.published == []


async def test_http_replay_endpoint():
    from aiohttp.test_utils import TestClient, TestServer

    from ai_supervisor.http import SupervisorApi
    from ai_supervisor.service import Supervisor

    class NoSource:
        async def snapshot(self):  # pragma: no cover - tidak dipanggil
            raise AssertionError

    s = settings()
    acts, _, _ = make({1: letter("a")})
    client = TestClient(TestServer(SupervisorApi(Supervisor(s, NoSource()), s, actions=acts).app()))
    await client.start_server()
    auth = {"Authorization": "Bearer kunci"}
    assert (await client.post("/v1/dlq/replay", json={})).status == 401
    r = await client.post("/v1/dlq/replay", json={}, headers=auth)
    assert r.status == 200 and (await r.json())["dry_run"] is True
    assert (await client.post("/v1/dlq/replay", json={"limit": 0}, headers=auth)).status == 400
    assert (await client.post("/v1/dlq/replay", data=b"x", headers=auth)).status == 400
    r = await client.post("/v1/dlq/replay", json={"dry_run": False, "by": "ricco"}, headers=auth)
    assert (await r.json())["items"][0]["new_job_id"] == "rp-1-a"
    await client.close()


def test_settings_actions_default_off():
    assert SupervisorSettings(supervisor_api_key="k", metrics_port=0).supervisor_actions_enabled is False
