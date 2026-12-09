"""Cancel job agent-runner (V4 8b-2, ADR 0001 §5): kontrak sama dengan worker, sandbox ikut dihentikan."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest
from test_agent_runner import Alerts, FakeExecutor, job, make_settings

from agent_runner.cancel import request_run_cancel
from agent_runner.models import RunResult, RunState, RunStatus
from agent_runner.processor import RunProcessor, RunStateStore
from ai_worker.dlq import DeadLetterPublisher
from ai_worker.models import CancelRequest
from conftest import FakeJS, FakeKV, FakeMsg

REPOS = {"acme/app": {"url": "file:///dev/null", "profile": "node-postgres"}}


class SlowExecutor(FakeExecutor):
    """Outcome float = 'jalankan selama n detik' (bisa dibatalkan di tengah) lalu lulus; `before_return` dipanggil
    tepat sebelum hasil dikembalikan (untuk menyisipkan cancel sebelum commit)."""

    def __init__(self, s, *outcomes, before_return=None):
        super().__init__(s, *outcomes)
        self.before_return = before_return
        self.cancelled = False

    async def run(self, job, attempt):
        out = self.outcomes[0]
        if isinstance(out, float):
            self.outcomes[0] = True
            try:
                await asyncio.sleep(out)
            except asyncio.CancelledError:
                self.cancelled = True  # executor asli: `docker rm -f` + cleanup sandbox di sini
                raise
        result = await super().run(job, attempt)
        if self.before_return:
            await self.before_return()
        return result


def make(tmp_path, *outcomes, before_return=None, **kw):
    kw.setdefault("repos", REPOS)
    kw.setdefault("events_enabled", True)
    s = make_settings(tmp_path, **kw)
    js, kv = FakeJS(), FakeKV()
    store = RunStateStore(kv)
    ex = SlowExecutor(s, *outcomes, before_return=before_return)
    p = RunProcessor(s, store=store, js=js, executor=ex, dlq=DeadLetterPublisher(js, s.nats_dlq_subject, 1),
                     alerter=Alerts())
    return p, js, store, ex


def events(js) -> list[str]:
    return [subj.rsplit(".", 1)[1] for subj, *_ in js.published if subj.startswith("ai.events.job.")]


async def state_of(store, job_id="run-1") -> RunState:
    st, _ = await store.get(job_id)
    assert st is not None
    return st


async def wait_running(store, job_id="run-1"):
    for _ in range(100):
        st, _ = await store.get(job_id)
        if st is not None and st.status == RunStatus.RUNNING:
            return
        await asyncio.sleep(0.01)
    pytest.fail("job tidak pernah running")


# --------------------------------------------------------------------------- request_run_cancel

async def test_request_cancel_states():
    store = RunStateStore(FakeKV())
    out = await request_run_cancel(store, "baru", reason="r", by="gw")
    assert out.outcome == "cancelled" and out.state.status == RunStatus.CANCELLED and not out.signal

    await store.claim("q", RunState(status=RunStatus.QUEUED, runner_id="gateway"), None)
    assert (await request_run_cancel(store, "q", reason="r", by="gw")).outcome == "cancelled"

    await store.claim("live", RunState(status=RunStatus.RUNNING, runner_id="x", attempts=1,
                                       lease_until=time.time() + 60), None)
    out = await request_run_cancel(store, "live", reason="pertama", by="gw")
    assert out.outcome == "cancelling" and out.signal
    assert out.state.status == RunStatus.RUNNING and out.state.cancel_requested.reason == "pertama"
    again = await request_run_cancel(store, "live", reason="kedua", by="gw")
    assert again.outcome == "cancelling" and again.state.cancel_requested.reason == "pertama"

    await store.claim("dead", RunState(status=RunStatus.RUNNING, runner_id="x", attempts=1,
                                       lease_until=time.time() - 1), None)
    assert (await request_run_cancel(store, "dead", reason="r", by="gw")).outcome == "cancelled"

    await store.claim("done", RunState(status=RunStatus.COMPLETED, runner_id="x", attempts=1), None)
    out = await request_run_cancel(store, "done", reason="r", by="gw")
    assert out.outcome == "conflict" and out.state.status == RunStatus.COMPLETED


# --------------------------------------------------------------------------- processor

async def test_cancelled_job_is_acked_without_running(tmp_path):
    p, js, store, ex = make(tmp_path, True)
    await request_run_cancel(store, "run-1", reason="r", by="gw")
    msg = FakeMsg(job(), subject="jobs.agent.run")
    await p.handle(msg)
    assert msg.actions == [("ack", None)] and ex.calls == 0 and js.on("jobs.agent.completed") == []


async def test_dead_owner_cancel_is_finished(tmp_path):
    p, js, store, ex = make(tmp_path, True)
    await store.claim("run-1", RunState(status=RunStatus.RUNNING, runner_id="mati", attempts=1, lease_until=0,
                                        cancel_requested=CancelRequest(reason="r", by="gw")), None)
    msg = FakeMsg(job(), subject="jobs.agent.run")
    await p.handle(msg)
    assert msg.actions == [("ack", None)] and ex.calls == 0
    assert (await state_of(store)).status == RunStatus.CANCELLED and events(js) == ["cancelled"]


async def test_inflight_cancel_by_signal_stops_sandbox(tmp_path):
    p, js, store, ex = make(tmp_path, 5.0, cancel_enabled=True)
    msg = FakeMsg(job(), subject="jobs.agent.run")
    t0 = time.monotonic()
    task = asyncio.create_task(p.handle(msg))
    await wait_running(store)
    out = await request_run_cancel(store, "run-1", reason="salah repo", by="gw")
    assert out.signal
    await p.check_cancel("run-1")
    await asyncio.wait_for(task, 3)
    assert time.monotonic() - t0 < 2 and ex.cancelled
    assert msg.final == "term" and not any(a == "nak" for a, _ in msg.actions)
    st = await state_of(store)
    assert st.status == RunStatus.CANCELLED and st.cancel_requested.reason == "salah repo" and st.result is None
    assert js.on("jobs.agent.completed") == [] and js.on("jobs.agent.dlq") == []
    assert events(js) == ["started", "cancelled"]


async def test_inflight_cancel_without_signal_is_found_by_poll(tmp_path):
    p, _js, store, ex = make(tmp_path, 5.0, cancel_enabled=True, cancel_poll_interval=0.2)
    msg = FakeMsg(job(), subject="jobs.agent.run")
    task = asyncio.create_task(p.handle(msg))
    await wait_running(store)
    await request_run_cancel(store, "run-1", reason="r", by="gw")  # sinyal hilang
    await asyncio.wait_for(task, 2)
    assert ex.cancelled and msg.final == "term" and (await state_of(store)).status == RunStatus.CANCELLED


async def test_cancel_before_commit_wins(tmp_path):
    holder: dict[str, Any] = {}

    async def cancel_now():
        await request_run_cancel(holder["store"], "run-1", reason="telat", by="gw")

    p, js, store, _ex = make(tmp_path, True, before_return=cancel_now)
    holder["store"] = store
    msg = FakeMsg(job(), subject="jobs.agent.run")
    await p.handle(msg)
    assert msg.final == "term" and (await state_of(store)).status == RunStatus.CANCELLED
    assert js.on("jobs.agent.completed") == []


async def test_cancel_during_infra_error_beats_retry(tmp_path):
    from agent_runner.sandbox import InfraError

    p, _js, store, ex = make(tmp_path, InfraError("docker down"))
    orig = ex.run

    async def run(job_, attempt):
        await request_run_cancel(store, "run-1", reason="r", by="gw")
        return await orig(job_, attempt)
    ex.run = run
    msg = FakeMsg(job(), subject="jobs.agent.run")
    await p.handle(msg)
    assert msg.final == "term" and (await state_of(store)).status == RunStatus.CANCELLED


async def test_signal_for_unrequested_job_is_ignored(tmp_path):
    p, js, _store, _ex = make(tmp_path, 0.3, cancel_enabled=True)
    msg = FakeMsg(job(), subject="jobs.agent.run")
    task = asyncio.create_task(p.handle(msg))
    await asyncio.sleep(0.1)
    await p.check_cancel("run-1")
    await p.check_cancel("job-lain")
    await task
    assert msg.final == "ack" and len(js.on("jobs.agent.completed")) == 1


async def test_shutdown_still_naks(tmp_path):
    p, _js, store, ex = make(tmp_path, 5.0, cancel_enabled=True)
    msg = FakeMsg(job(), subject="jobs.agent.run")
    task = asyncio.create_task(p.handle(msg))
    await wait_running(store)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert msg.final == "nak" and ex.cancelled
    assert (await state_of(store)).status == RunStatus.RETRY_WAIT


# --------------------------------------------------------------------------- gateway

KEY = {"X-API-Key": "kunci"}


@pytest.fixture
async def cgw(tmp_path):
    from aiohttp.test_utils import TestClient, TestServer

    from agent_runner.gateway import RunnerGateway

    clients = []

    async def build(enabled: bool):
        s = make_settings(tmp_path, repos=REPOS, gateway_api_key="kunci", gateway_max_wait=3,
                          cancel_enabled=enabled)
        kv, js = FakeKV(), FakeJS()
        store = RunStateStore(kv)
        client = TestClient(TestServer(RunnerGateway(s, store, js).app()))
        await client.start_server()
        clients.append(client)
        return client, store, js

    yield build
    for c in clients:
        await c.close()


async def test_gateway_delete_disabled(cgw):
    client, *_ = await cgw(False)
    resp = await client.delete("/v1/runs/run-1", headers=KEY)
    assert resp.status == 403 and (await resp.json())["reason"] == "cancel_disabled"


async def test_gateway_delete_flow(cgw):
    client, store, js = await cgw(True)
    assert (await client.delete("/v1/runs/BAD%20ID", headers=KEY)).status == 400
    assert (await client.delete("/v1/runs/run-1")).status == 401

    await client.post("/v1/runs", json=job(), headers=KEY)
    js.published.clear()
    resp = await client.delete("/v1/runs/run-1?reason=salah%20kirim", headers=KEY)
    body = await resp.json()
    assert resp.status == 200 and body["status"] == "cancelled"
    assert body["cancel_requested"]["reason"] == "salah kirim" and body["cancel_requested"]["by"] == "gateway"
    again = await client.post("/v1/runs", json=job(), headers=KEY)
    assert (await again.json())["status"] == "cancelled" and js.published == []

    await store.claim("run-2", RunState(status=RunStatus.RUNNING, runner_id="r", attempts=1,
                                        lease_until=time.time() + 60), None)
    resp = await client.delete("/v1/runs/run-2", headers=KEY)
    assert resp.status == 202 and (await resp.json())["status"] == "running"
    assert js.published[-1][0] == "ai.control.cancel"

    result = RunResult(job_id="run-3", repo="acme/app", ref="main", commit="abc", task="test", passed=True,
                       summary="ok", steps=[], duration_ms=1, attempt=1, runner_id="r")
    await store.put("run-3", RunState(status=RunStatus.COMPLETED, runner_id="r", attempts=1, result=result))
    resp = await client.delete("/v1/runs/run-3", headers=KEY)
    assert resp.status == 409 and (await resp.json())["status"] == "completed"


async def test_shutdown_after_cancel_requested_does_not_revive_job(tmp_path):
    p, _js, store, _ex = make(tmp_path, 5.0)  # CANCEL_ENABLED mati: tidak ada sinyal/polling
    msg = FakeMsg(job(), subject="jobs.agent.run")
    task = asyncio.create_task(p.handle(msg))
    await wait_running(store)
    await request_run_cancel(store, "run-1", reason="r", by="gw")
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert msg.final == "term" and (await state_of(store)).status == RunStatus.CANCELLED
